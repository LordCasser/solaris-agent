# Solaris Agent for Python

`solaris-agent`（Python 包 `solaris_agent`，当前版本 **`0.8.0`**，要求 Python >= 3.12）是 Solaris Agent 的原生异步进程内 SDK，完整实现 Layers 1–5 统一 `Conversation` 运行时、`0.5.0` 多协议/多模态图片/有界观察流、`0.6.0` 通用 `SettleGate`/结构化 `TaskBoard`/`fork_session`、`0.7.0` 声明式存储布局/中性 `.lock`/会话级排他锁，以及 **`0.8.0` 动态宿主能力表面与中性 `ToolPool`**：

- **Layer 1 (`conversation-core`)**：统一声明式 `define_profile`（`open | strict | collaborative` + `submit_turn_output`）、`Session` + `ConversationRegistry` 树形拓扑守卫（中性 `toolPool` 单调收敛、`maxActiveChildren`、`reparent` 单调深度收紧、后代取消隔离、对话级自定义隔离 `metadata` 与 `ToolContext.conversation_metadata` 只读透传）、Layer 4a/4b 同源提示词装配与三维正交配额；完全剥离业务 IAM/`sources`。
- **Layer 2 (`scheduler-and-directives`)**：单一自动重叠五车道 `TurnScheduler`（业务工具零 Schema 污染）与 11 相位 `ConversationTurnDriver`，正交 `Directive = Control × BehaviorSet`（含 `tools: list[str] | None` 池边界校验 `403 tool-outside-pool` / 清除收窄、`allowAskUser` 槽位与多模态图文 `message`）三段式幂等事务与持久化 `PendingDirective`，以及全领域工具实时 `reportProgress` 进度回调。
- **Layer 3 (`sideband-and-collaboration`)**：100% Prefix KV Cache 命中的 `conversation.sideband` / `probe` 原语（支持 `tools_mode: "inherit" | "disabled"` 双模式）、`stagedBackfills`、`conversation_ask`（默认 `"inherit"`） / `conversation_send` 与宿主非人类异步事件投递 `post_event`（支持 `coalesce_key` 原地合并与 `Paused`/`ask_user` 安全保护）成对 `synthetic: True` 工具交换，以及四源唤醒的 `conversation_observe(wait=true)` 与 `DependencyWaitGraph` 死锁防环。
- **Layer 4 (`selective-unit-compaction`)**：闭合上下文单元（`u_<N>` 原子单元 / `c_<N>` 摘要锚点双命名空间）、`CompactionPlanSchema` 选择性跨度压缩、双水位单飞协同（0.75 异步 / 0.95 阻塞降级）、带保留重点 `compact(focus=..., model=..., tools_mode=...)` 后台抢占与紧凑 `4096` 输出预算锚定（`scope: "replaced_history_only"`）、实时窗口预算 `context()` / `context_budget()`、物理序 `recall_context` 与分支 `rewind` 视图继承。
- **Layer 5 (`hitl-interaction-channel`)**：基于 `SessionJournal` 持久化的 `session.interactions` 待回复队列、`ask_user` 零槽位挂起与默认降级、非阻塞槽位 `tool_approval`（`Tool > Profile > "never"`）、有界超时与真实 `SIGKILL` 恢复续跑。
- **v0.5.0 内置三协议、多模态图片、有界 `WatchStream` 与运行时加固**：原生内置 `ChatCompletions`（含图工具回执原位占位绝不伪造 `role: "user"`）、无状态 `OpenAIResponses`（`store: False`、严格同源绑定的 `encrypted_content` 透传）与 `AnthropicMessages`（`messages[0].role == "user"` 兜底、最多 4 个 `cache_control` 断点、含 `max` 档位的统一 `thinking.budget_tokens` 钳位、尾部无签名 `assistant` 自动省略 `thinking`、严格同源签名回传与总量 `Usage` 归一化）及 `DefaultProtocol`；支持唯一规范形态 `{type, mediaType, data}` 的 PNG/JPEG/WebP/GIF 魔数与非零尺寸校验、`> 8 KiB` 默认 `artifacts/<sha256>.bin`（`'flat'` 布局为 `<session>.artifacts/<sha256>.bin`）内容寻址原子落盘、有界工具 `to_model_parts`、视觉瓦片预算估算、当次 `modality-not-supported` 预检与历史纯文本模型占位降级；提供每订阅者有界 `WatchStream`（首帧 `snapshot`、14 类全事件族与溢出 `503 slow-observer(lastCommitSeq)`）及 `VolumeLock` `CLOEXEC` 子进程句柄隔离。
- **v0.6.0 通用 `SettleGate`、结构化 `TaskBoard`、安全派生元数据与 `fork_session`**：`CompletionGate` 统一支持 `open`/`collaborative`/`strict` 三模式 `onBeforeSettle`、命名 `settlePresets` 与运行时 `Directive` `settlePolicy(preset: str | None)` 切换、带 KV 前缀复用的候选可见 `ctx.probe()`、成对 `synthetic: True` `completion_settle_feedback` 轮内自检弹回（零伪造 `user`、零提前唤醒 `observe(wait=True)`）、`Paused(host_pause)` + `pauseNote` 与 `strict` 无重调恢复；提供渐进式每对话 `TaskBoard`（`conv:<cid>:board`、零槽位 `task_board` 工具、100% KV 安全的瞬态 Layer 7 通知管线与 Anthropic Extended Thinking/Breakpoint #3 保护、`requireCleanOnSettle`、`tree | ancestors | self` 拓扑可见性及 `WatchStream` `task_board` 事件）；公开导出 `DefaultProtocol`，对齐四类宿主回调的 `conversation_metadata` 并提供并发预占防竞态的 `resolve_spawn_metadata` 钩子；新增原生存储层 `AgentServer.fork_session`（静默性校验、历史 `point_id` 分叉、废弃回退分支与无关 `<sha256>` 产物过滤及连续序号重写）。
- **v0.7.0 声明式存储布局、中性 `.lock` 与会话级排他锁**：公开导出冻结配置 `StorageOptions` 并在 `create_agent_server(..., storage=...)` 同步按 UTF-8 字节长度校验 5 个正交存储字段（`lock_scope`、`lock_file`、`layout`、`sessions_dir`、`journal_file`，兼容 camelCase 字典键，违规先于建目录/加锁以 `400 invalid-server-config` 拒绝）；默认切换为中性无品牌锁文件名 `.lock` 与内聚 `'per-session-dir'` 布局（`<sessionsRoot>/<sid>/{journal.jsonl, artifacts/, index/, skills.json, <lockFile>?}`，保留 `'flat'` 兼容布局），启动时零写入探测布局错配并立即释放卷锁报 `409 storage-layout-mismatch`；派生索引 `manifest.session.sessionId` 显式绑定会话身份；POSIX 锁加锁后核对 `(st_dev, st_ino)` 防过期 inode 脑裂，大小写不敏感文件系统（macOS/Windows）通过日志底层文件身份反查与权威 `session:meta.sessionId` 核验阻断别名双开/误删；`lock_scope="session"` 支持多进程共享 `data_dir` 并发操作不同会话，历史 `point_id` `fork_session` 以严格零副作用只读快照实现跨进程并发无锁分叉，`delete_session` 拒绝直接删除未打开的非静止崩溃会话（`409 session-busy`）并在持锁状态下原子移出后解锁清理，配合单飞 `Session.close()` / `AgentServer.close()`。
- **v0.8.0 动态宿主能力表面与中性 `ToolPool`**：
  - **工具分类与分区**：`define_tool` / `ToolDefinition` 新增可选 `kind`（默认 `"custom"`，`define_mcp_tools` 自动标 `"mcp"`）、`group`（核心工具恒为 `"default"`，动态组键禁止 `"default"`）与 `delivery`（`"eager" | "deferred"`）；`RESERVED_TOOL_NAMES` 新增 `"tool_changes_notice"`；核心工具与动态 `tool_groups` 清晰分区（`Profile.tools` / `deferred_tools` / `serialTools` 仅引用核心工具，缺席报 `400 tool-not-registered`，跨组/同组重名报 `409 tool-name-conflict`）。
  - **中性 `ToolPool` 与 Schema v5**：`SESSION_SCHEMA_VERSION = 5`（`open_session`、`fork_session` 与未打开 `delete_session` 均在解析对话记录前校验 `schemaVersion == 5`，不匹配报 `409 session-schema-unsupported`）；`Profile.tool_pool`（默认 `mode="locked"`，`dynamic` 支持 `"*"`/`<prefix>*`/精确组模式、`dynamic_delivery` 与 `discovery="auto"|"always"`）及 `ConversationRecord.toolPool` 取代 `birthTools`；委派派生严格基于父边界单调收敛（`dynamic + dynamic` 实体化 `allowedTools` 与规范 `intersect_group_patterns`）；实现描述符升级 `version: 5`（纳入 `toolPool` 与核心工具元数据，排除动态 `tool_groups`）。
  - **单一原子热更新 `server.update_surface(...)`**：按唯一锁序 `update_lock -> 全打开会话 commit_lock(升序) -> 不可变 HostSurfaceSnapshot 切换` 串行化并带 `contextvars` 重入守卫（`409 reentrant-surface-update`）；全分支引用完整性校验拒绝删除在用 Profile（`409 surface-in-use`）或 Model（`409 model-in-use`）；解耦闭包刷新与规范等价（同 Schema 重连 `changed=False`、不升 `generation`、零噪音通知但替换新执行体并返回 `retired` 排空 Future）；仅对原本 `compatible == True` 的会话同步推进 `BINDING_KEY`；支持 `refresh_open_session_skills=True` 两阶段原子替换冻结 `skills.json`（冷开/恢复零访问原技能目录）。
  - **三层覆盖栈与四段稳定工具序**：`session.set_overrides(patch, scope="memory"|"session")` 与 `session.overrides()` 构建 `Layer 3 (memory) > Layer 2 (session:overrides 随 rewind/fork/open 演进) > Layer 1 (server)` 解析栈；`server.list_tools` / `session.list_tools` 返回六态解析结果、决定层 `overrideScope` 与准入标志；出站 `tools` 严格遵循四段序（非延迟核心 -> 固定内置系统 -> `eager` 动态组 -> 物理 `commitSeq` 准入延迟），`discovery="always"` 保持异步 MCP 到达前后前缀逐字节恒定，活跃后台任务保活 `background_task`。
  - **Layer 7 `<tool_changes>`、三处派发前复核、`tools_changed` 与 `sideband.tools_mode`**：`FrozenRequest` 统一承载有序 `layer7Notices`（`[task_board_notice, tool_changes_notice]`）、`announcedToolPool` 与 `toolFingerprints`；`anthropic_messages` 通过 `while` 循环自尾剥离全部 `LAYER7_NOTICE_NAMES` 合成对保护 Breakpoint #3 与 Extended Thinking；`<tool_changes>` 仅报组/工具名级增减且严格有界（UTF-8 `<= 2048` 字节条目边界截断）；三处派发前原子复核守卫在工具禁用或指纹变化时零执行返回 `not-executed` + `tool-disabled` / `tool-changed`；`WatchStream` 新增第 14 类 `tools_changed` 事件；`sideband`/`probe`/`ctx.probe`/`compaction` 支持 `tools_mode="inherit"|"disabled"`（`"disabled"` 省略 `tools`/`toolChoice` 并将历史工具调用与回执折叠为纯文本）。

> **从 `0.7.0` 升级至 `0.8.0` 须知**：`0.8.0` 将持久化会话 Schema 升级至 `SESSION_SCHEMA_VERSION = 5`（以中性 `toolPool` 取代 `birthTools`），旧版 `schemaVersion < 5` 的历史会话日志在 `open_session`、`fork_session` 与未打开 `delete_session` 时均以 `409 session-schema-unsupported` 显式拒绝，不再提供旧版静默兼容读取；`Directive(type="tools")` 越界错误码由 `400 tool-not-allowed` 中性化为 `403 tool-outside-pool`（传 `tools: None` 可清除收窄）。

跨语言共同行为规格见根 [openspec/](../openspec/README.md)，Python 实现约束见 [python/openspec/](openspec/README.md)。

## 快速验证

核心包默认零第三方强依赖（`dependencies = []`），可选 extra：`solaris-agent[aiohttp]`、`solaris-agent[mcp]`、`solaris-agent[dev]`。

```sh
cd python
.venv/bin/python -m pytest -q tests
.venv/bin/python scripts/check-package.py
.venv/bin/python scripts/check-package.py --mcp
```

## 公开导出入口（`solaris_agent/__init__.py`）

| 类别 | 导出符号 | 说明 |
|---|---|---|
| 服务宿主入口 | `create_agent_server`、`AgentServer`、`HostSurfaceSnapshot`、`ToolGroupState`、`StorageOptions`、`DefaultProtocol` | 校验声明式存储布局与锁配置、Profile、Provider 目录、核心工具、动态 `tool_groups`、`workspace_instructions`、可选 MCP 源与 `resolve_spawn_metadata` 钩子；提供 `update_surface`、`list_tools`、会话创建/打开/删除与存储级 `fork_session` |
| 声明工厂与常量 | `define_profile`、`define_tool`、`define_mcp_tools`、`ProfileDefinition`、`ToolDefinition`、`ToolGroupUpdate`、`McpToolSource`、`RESERVED_TOOL_NAMES`、`LAYER7_NOTICE_NAMES`、`SESSION_SCHEMA_VERSION`、`DEFAULT_TOOL_GROUP`、`DEFAULT_TOOL_KIND`、`DEFAULT_MAX_SETTLE_BOUNCES`、`DEFAULT_TASK_BOARD_*`、`intersect_group_patterns` | 声明统一 Profile（含 `tool_pool`、`completion.onBeforeSettle`/`settlePresets`、`context.compaction.toolsMode` 与 `task_board`）、带分类元数据的领域工具、动态工具组更新与可选 stdio MCP 工具源 |
| 会话句柄类型 | `Session`、`ConversationHandle`、`ConversationRegistry`、`InteractionChannel`、`WatchStream` | 多对话操控（含 `toolPool`、`metadata` 隔离、`set_overrides`/`overrides`、`list_tools` 与 `task_board()`）、正交 `Directive`（含 `tools: list[str] \| None`、`settlePolicy`）、宿主异步事件 `post_event`、双模式旁路 `sideband`/`probe(tools_mode=...)`、选择性压缩 `compact(focus=..., tools_mode=...)`、实时预算 `context_budget()`、14 类有界观察流与持久化 HITL 队列 |
| 错误与时钟 | `ServiceError`、`ModelError`、`SystemClock`、`clock`、`use_clock` | 结构化错误契约与可注入确定性 UTC 时钟 |

## 模块导航

- [src/solaris_agent/](src/solaris_agent/README.md)：严格无环且扁平化的 6 层 Python 源码分层（L0 `errors.py`/`util/` -> L1 `definitions/`/`records/` -> L2 `storage/`/`llm/` -> L3 `surface/` -> L4 `runtime/` -> L5 `observation/`/`session/`/`server/`）与全部子模块入口。
- [examples/](examples/README.md)：基于标准库的最小 HTTP 交付层示例。
- [scripts/](scripts/README.md)：源码外 wheel 打包与独立虚拟环境消费验证脚本。
- [tests/](tests/README.md)：Layers 1–5 功能、多协议与多模态、有界观察流、对抗回归、底层存储与真实子进程 `SIGKILL` 恢复测试套件。
