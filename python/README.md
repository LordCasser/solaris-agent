# Solaris Agent for Python

`solaris-agent`（Python 包 `solaris_agent`，当前版本 **`0.7.0`**，要求 Python >= 3.12）是 Solaris Agent 的原生异步进程内 SDK，完整实现 Layers 1–5 统一 `Conversation` 运行时、`0.5.0` 多协议/多模态图片/有界观察流、`0.6.0` 通用 `SettleGate`/结构化 `TaskBoard`/`fork_session` 与 `0.7.0` 声明式存储布局、中性 `.lock` 与会话级排他锁：

- **Layer 1 (`conversation-core`)**：统一声明式 `define_profile`（`open | strict | collaborative` + `submit_turn_output`）、`Session` + `ConversationRegistry` 树形拓扑守卫（`birthTools` 交集、`maxActiveChildren`、`reparent` 单调深度收紧、后代取消隔离、对话级自定义隔离 `metadata` 与 `ToolContext.conversation_metadata` 只读透传）、Layer 4a/4b 同源提示词装配与三维正交配额；完全剥离业务 IAM/`sources`。
- **Layer 2 (`scheduler-and-directives`)**：单一自动重叠五车道 `TurnScheduler`（业务工具零 Schema 污染）与 11 相位 `ConversationTurnDriver`，正交 `Directive = Control × BehaviorSet`（含 `allowAskUser` 槽位与多模态图文 `message`）三段式幂等事务与持久化 `PendingDirective`，以及全领域工具实时 `reportProgress` 进度回调。
- **Layer 3 (`sideband-and-collaboration`)**：100% Prefix KV Cache 命中的 `conversation.sideband` / `probe` 原语、`stagedBackfills`、`conversation_ask` / `conversation_send` 与宿主非人类异步事件投递 `post_event`（支持 `coalesce_key` 原地合并与 `Paused`/`ask_user` 安全保护）成对 `synthetic: True` 工具交换，以及四源唤醒的 `conversation_observe(wait=true)` 与 `DependencyWaitGraph` 死锁防环。
- **Layer 4 (`selective-unit-compaction`)**：闭合上下文单元（`u_<N>` 原子单元 / `c_<N>` 摘要锚点双命名空间）、`CompactionPlanSchema` 选择性跨度压缩、双水位单飞协同（0.75 异步 / 0.95 阻塞降级）、带保留重点 `compact(focus=..., model=...)` 后台抢占与紧凑 `4096` 输出预算锚定（`scope: "replaced_history_only"`）、实时窗口预算 `context()` / `context_budget()`、物理序 `recall_context` 与分支 `rewind` 视图继承。
- **Layer 5 (`hitl-interaction-channel`)**：基于 `SessionJournal` 持久化的 `session.interactions` 待回复队列、`ask_user` 零槽位挂起与默认降级、非阻塞槽位 `tool_approval`（`Tool > Profile > "never"`）、有界超时与真实 `SIGKILL` 恢复续跑。
- **v0.5.0 内置三协议、多模态图片、有界 `WatchStream` 与运行时加固**：原生内置 `ChatCompletions`（含图工具回执原位占位绝不伪造 `role: "user"`）、无状态 `OpenAIResponses`（`store: False`、严格同源绑定的 `encrypted_content` 透传）与 `AnthropicMessages`（`messages[0].role == "user"` 兜底、最多 4 个 `cache_control` 断点、含 `max` 档位的统一 `thinking.budget_tokens` 钳位、尾部无签名 `assistant` 自动省略 `thinking`、严格同源签名回传与总量 `Usage` 归一化）及 `DefaultProtocol`；支持唯一规范形态 `{type, mediaType, data}` 的 PNG/JPEG/WebP/GIF 魔数与非零尺寸校验、`> 8 KiB` 默认 `artifacts/<sha256>.bin`（`'flat'` 布局为 `<session>.artifacts/<sha256>.bin`）内容寻址原子落盘、有界工具 `to_model_parts`、视觉瓦片预算估算、当次 `modality-not-supported` 预检与历史纯文本模型占位降级；提供每订阅者有界 `WatchStream`（首帧 `snapshot`、13 类全事件族与溢出 `503 slow-observer(lastCommitSeq)`）及 `VolumeLock` `CLOEXEC` 子进程句柄隔离。
- **v0.6.0 通用 `SettleGate`、结构化 `TaskBoard`、安全派生元数据与 `fork_session`**：`CompletionGate` 统一支持 `open`/`collaborative`/`strict` 三模式 `onBeforeSettle`、命名 `settlePresets` 与运行时 `Directive` `settlePolicy(preset: str | None)` 切换、带 KV 前缀复用的候选可见 `ctx.probe()`、成对 `synthetic: True` `completion_settle_feedback` 轮内自检弹回（零伪造 `user`、零提前唤醒 `observe(wait=True)`）、`Paused(host_pause)` + `pauseNote` 与 `strict` 无重调恢复；提供渐进式每对话 `TaskBoard`（`conv:<cid>:board`、零槽位 `task_board` 工具、100% KV 安全的瞬态 Layer 7 `task_board_notice` 与 Anthropic Extended Thinking/Breakpoint #3 保护、`requireCleanOnSettle`、`tree | ancestors | self` 拓扑可见性及 `WatchStream` 第 13 类 `task_board` 事件）；公开导出 `DefaultProtocol`，对齐四类宿主回调的 `conversation_metadata` 并提供并发预占防竞态的 `resolve_spawn_metadata` 钩子；新增原生存储层 `AgentServer.fork_session`（静默性校验、历史 `point_id` 分叉、废弃回退分支与无关 `<sha256>` 产物过滤及连续序号重写）。
- **v0.7.0 声明式存储布局、中性 `.lock` 与会话级排他锁**：公开导出冻结配置 `StorageOptions` 并在 `create_agent_server(..., storage=...)` 同步按 UTF-8 字节长度校验 5 个正交存储字段（`lock_scope`、`lock_file`、`layout`、`sessions_dir`、`journal_file`，兼容 camelCase 字典键，违规先于建目录/加锁以 `400 invalid-server-config` 拒绝）；默认切换为中性无品牌锁文件名 `.lock` 与内聚 `'per-session-dir'` 布局（`<sessionsRoot>/<sid>/{journal.jsonl, artifacts/, index/, <lockFile>?}`，保留 `'flat'` 兼容布局），启动时零写入探测布局错配并立即释放卷锁报 `409 storage-layout-mismatch`；派生索引 `manifest.session.sessionId` 显式绑定会话身份；POSIX 锁加锁后核对 `(st_dev, st_ino)` 防过期 inode 脑裂，大小写不敏感文件系统（macOS/Windows）通过日志底层文件身份反查与权威 `session:meta.sessionId` 核验阻断别名双开/误删；`lock_scope="session"` 支持多进程共享 `data_dir` 并发操作不同会话（同会话争用返回 `409 session-already-open`，不存在会话返回 `404` 且零孤儿目录/锁），历史 `point_id` `fork_session` 以严格零副作用只读快照实现跨进程并发无锁分叉，`delete_session` 拒绝直接删除未打开的非静止崩溃会话（`409 session-busy`）并在持锁状态下原子移出后解锁清理，配合单飞 `Session.close()` / `AgentServer.close()`。

> **从 `0.6.0` 升级至 `0.7.0` 须知**：`0.7.0` 将默认锁文件名由 `.solaris-agent.lock` 切换为 `.lock`、默认布局由 `'flat'` 切换为 `'per-session-dir'`，因此 `0.6` 与 `0.7` 进程不可混跑于同一 `data_dir`。升级前请先停止全部 `0.6` 实例；若需原地沿用既有扁平数据卷，请显式传入 `storage=StorageOptions(layout="flat", lock_file=".solaris-agent.lock")`（否则以默认 `'per-session-dir'` 启动既有扁平卷会触发 `409 storage-layout-mismatch` 保护而拒绝启动）。锁文件属于 SDK 内部资源，宿主进程内代码不得直接打开或关闭锁文件。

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
| 服务宿主入口 | `create_agent_server`、`AgentServer`、`StorageOptions`、`DefaultProtocol` | 校验声明式存储布局与锁配置、Profile、Provider 目录、工具、可选 MCP 源与 `resolve_spawn_metadata` 钩子，按 `volume` 或 `session` 粒度管理排他锁与会话创建、打开、删除及存储级 `fork_session`（默认挂载且公开导出 `DefaultProtocol`） |
| 声明工厂与常量 | `define_profile`、`define_tool`、`define_mcp_tools`、`ProfileDefinition`、`ToolDefinition`、`McpToolSource`、`RESERVED_TOOL_NAMES`、`DEFAULT_MAX_SETTLE_BOUNCES`、`DEFAULT_TASK_BOARD_*` | 声明统一 Profile（含 `completion.onBeforeSettle`/`settlePresets` 与 `task_board`）、领域工具及可选 stdio MCP 工具源 |
| 会话句柄类型 | `Session`、`ConversationHandle`、`ConversationRegistry`、`InteractionChannel`、`WatchStream` | 多对话操控（含 `metadata` 隔离与 `task_board()` 读取）、正交 `Directive`（含 `settlePolicy`）、宿主异步事件 `post_event`、旁路 `sideband`/`probe`、选择性压缩 `compact(focus=...)`、实时预算 `context_budget()`、有界观察流与持久化 HITL 队列 |
| 错误与时钟 | `ServiceError`、`ModelError`、`SystemClock`、`clock`、`use_clock` | 结构化错误契约与可注入确定性 UTC 时钟 |

## 模块导航

- [src/solaris_agent/](src/solaris_agent/README.md)：源码分层与全部子模块入口。
- [examples/](examples/README.md)：基于标准库的最小 HTTP 交付层示例。
- [scripts/](scripts/README.md)：源码外 wheel 打包与独立虚拟环境消费验证脚本。
- [tests/](tests/README.md)：Layers 1–5 功能、多协议与多模态、有界观察流、对抗回归、底层存储与真实子进程 `SIGKILL` 恢复测试套件。
