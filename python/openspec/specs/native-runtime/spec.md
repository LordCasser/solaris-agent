# native-runtime Specification

## Purpose

规定 Solaris Python SDK 的原生实现约束：包导出面、`asyncio` 单事件循环与无 `await` 同步提交段、内置三模型协议与多模态附件存储引擎、声明式存储布局与跨平台卷锁/会话锁/派生索引、有界观察流、通用结算门控（`SettleGate`）、每对话结构化任务板（`TaskBoard`）、存储层会话分叉（`fork_session`）、动态宿主能力表面（`HostSurfaceSnapshot`、`update_surface`）、中性 `ToolPool`、Schema v5、三层覆盖栈、Layer 7 `<tool_changes>` 与三处派发前原子复核、双模式 `sideband`、错误映射、可选依赖边界以及 Layers 1–5 与 `v0.5.0`/`v0.6.0`/`v0.7.0`/`v0.8.0` 各能力在 `python/src/solaris_agent/` 扁平 6 层无环目录（L0 `errors.py`/`util/` -> L1 `definitions/`/`records/` -> L2 `storage/`/`llm/` -> L3 `surface/` -> L4 `runtime/` -> L5 `observation/`/`session/`/`server/`）内的模块落点。共同功能、公开语义、幂等、停止、冻结请求、旁路采样、选择性压缩、多模态图片、有界 `WatchStream`、HITL 交互与崩溃恢复语义由根 OpenSpec 规定；本规格仅说明 Python 如何兑现它们，链接[根共享规格](../../../../openspec/specs/)，不复制共同行为条款。

本规格按语言分层引用：[multilanguage-sdk](../../../../openspec/specs/multilanguage-sdk/spec.md)、[conversation-runtime](../../../../openspec/specs/conversation-runtime/spec.md)、[async-execution-engine](../../../../openspec/specs/async-execution-engine/spec.md)、[sideband-and-collaboration](../../../../openspec/specs/sideband-and-collaboration/spec.md)、[context-compaction](../../../../openspec/specs/context-compaction/spec.md)、[human-interaction](../../../../openspec/specs/human-interaction/spec.md)、[session-service](../../../../openspec/specs/session-service/spec.md)、[session-configuration](../../../../openspec/specs/session-configuration/spec.md)、[tool-conversations](../../../../openspec/specs/tool-conversations/spec.md)、[timeline-branches](../../../../openspec/specs/timeline-branches/spec.md)、[model-catalog](../../../../openspec/specs/model-catalog/spec.md)、[usage-statistics](../../../../openspec/specs/usage-statistics/spec.md) 与 [conversation-delegation](../../../../openspec/specs/conversation-delegation/spec.md)。

实现位于 `python/src/solaris_agent/`（src 布局，公开包入口 `solaris_agent`），仅交付进程内 SDK；参考 HTTP 入口位于 `python/examples/http_server.py`，不进入核心包依赖。

## Requirements

### Requirement: 公开包入口与服务装配边界
Python SHALL 通过 `src/solaris_agent/__init__.py` 统一导出声明工厂与保留常量（`define_profile`、`define_tool`、`define_mcp_tools`、`ToolGroupUpdate`、`RESERVED_TOOL_NAMES`、`LAYER7_NOTICE_NAMES`、`SESSION_SCHEMA_VERSION`、`DEFAULT_TOOL_GROUP`、`DEFAULT_TOOL_KIND`、`DEFAULT_MAX_SETTLE_BOUNCES`、`DEFAULT_TASK_BOARD_VISIBILITY`、`DEFAULT_TASK_BOARD_STALE_STEPS`、`DEFAULT_TASK_BOARD_MAX_ITEMS`、`intersect_group_patterns`）、默认协议路由（`DefaultProtocol`）、存储布局配置（`StorageOptions`）、不可变表面类型与服务入口（`HostSurfaceSnapshot`、`ToolGroupState`、`create_agent_server`、`AgentServer`、`Session`、`ConversationHandle`、`ConversationRegistry`、`InteractionChannel`、`WatchStream`）及错误与时钟类型（`ServiceError`、`ModelError`、`SystemClock`、`clock`、`use_clock`），不暴露 `storage/` 内部实现类（`Journal`、`VolumeLock`、索引与路径解析辅助），且核心 `pyproject.toml` `dependencies` 保持零必选第三方依赖（`mcp` 与 `aiohttp` 仅作为 optional-dependencies 按需安装）。`create_agent_server` 同步校验 `storage`、`providers`、`profiles`、`default_profile_id`、`registered_tools`、`mcp_sources`、`tool_groups` 与 `workspace_instructions` 并先于任何建目录或加锁操作抛出结构化错误，默认挂载 `llm/default_protocol.py` 中的 `DefaultProtocol`，并支持可选 `resolve_spawn_metadata` 宿主钩子。

#### Scenario: 无可选依赖环境下消费公开包入口
- **WHEN** 宿主在源码目录外安装核心 wheel 且未安装 `mcp` 或 `aiohttp` extra
- **THEN** 公开包导入、会话创建、多轮工具执行、压缩、有界 `watch` 与 HITL 交互均正常工作且不引入内部 storage 符号

### Requirement: 内置三模型协议适配与多模态内容寻址存储
Python SHALL 在 `definitions/provider.py`、`llm/` 与 `records/media.py` 兑现多协议与多模态契约：
1. `validate_provider` 校验 `chat-completions`、`openai-responses`、`anthropic-messages` 三种协议及各自专属 `outputLimitField`，校验模型 `inputModalities` 与含 `max` 在内的 `thinkingBudgets`，且 `model_binding_hash` 对未声明新字段的默认 `chat-completions` 条目保持与 `0.4.0` 逐字节一致；
2. `llm/chat_completions.py` 对含图 `role: "tool"` 回执原位追加确定性图片占位说明而绝不伪造 `role: "user"`；`llm/openai_responses.py` 实现无状态 `store: False` 流式适配（含严格非空同源 `<providerId>/<modelId>` 绑定的 `encrypted_content` 推理透传、`sideband` 锁定 `tools` + `tool_choice: "none"` 或 `tools_mode="disabled"` 零工具字段与五维 `Usage`）；`llm/anthropic_messages.py` 保证 `messages[0].role == "user"`，在构建消息前通过 `while` 循环自尾向前剥离全部属于 `LAYER7_NOTICE_NAMES`（`task_board_notice`、`tool_changes_notice`）的连续瞬态合成对，在耐久性前缀锚定最多 4 个 `cache_control: {"type": "ephemeral"}` 断点与判定有签名 Extended Thinking 后再按原序折叠回尾部 `user` 文本块，实现统一 `thinking.budget_tokens` 钳位、尾部存在真实无签名 `assistant` 步时自动省略 `thinking`、严格非空同源 `signature`/`redactedData` 保留及总量 `Usage.input` 归一化；
3. `records/media.py` 严格限定图片输入唯一规范形态 `{"type", "mediaType", "data"}` 并校验 PNG/JPEG/WebP/GIF 魔数与非零像素尺寸（`<= 20 MiB`，拒绝外链 URL、`data:` 前缀、别名键及 `0x0` 尺寸），将 `> 8192` 字节图片先经临时文件、`fsync` 与 `os.replace` 原子写入会话统一 `artifacts/<sha256>.bin`（`'flat'` 布局为 `<session>.artifacts/<sha256>.bin`）后再提交日志引用，`runtime/tools/projection.py` 对 `to_model_parts` 文本块同样执行 `MAX_MODEL_TOOL_RECEIPT_CHARS` 有界截断，并在 `estimate_input_tokens` 中采用视觉瓦片公式估算 Token。

#### Scenario: 大尺寸多模态图片原子落盘与切换纯文本模型降级
- **WHEN** 视觉模型对话通过 `Directive` 或工具 `to_model_parts` 写入 `> 8 KiB` PNG 图片并随后切换至纯文本模型
- **THEN** 原始字节原子保存为会话附件目录下的 `<sha256>.bin` 且日志仅存 `artifactRef`，切换纯文本模型后出站消息自动替换为 `[Image omitted: ...]` 占位符而原图引用完好保留

### Requirement: 声明式存储布局、跨平台卷锁与会话锁及单文件原子日志
Python SHALL 在 `storage/layout.py`、`storage/lock.py`、`storage/journal.py`、`storage/journal_codec.py`、`storage/response.py`、`storage/journal_index.py` 与 `storage/fork.py` 实现持久化底层：
1. `storage/layout.py` 定义冻结 `StorageOptions`、`SessionPaths`、`resolve_storage_options`、`detect_storage_layout_mismatch`、`sessions_root_of`、`session_paths_of` 与 `list_stored_session_ids`：默认中性锁名 `".lock"` 与内聚 `'per-session-dir'` 布局（`<sessionsRoot>/<sid>/{<journalFile>, artifacts/, index/, <lockFile>?}`，所有工具证据、大响应 `.json` 与多模态 `.bin` 统一落于 `<sid>/artifacts/`），兼容 `'flat'` 布局；按 UTF-8 字节长度（`lock_file` `1..=128`、`sessions_dir` `0..=256`、`journal_file` `7..=128`）同步执行大小写不敏感保留名/复合后缀/SQLite sidecar 冲突、Windows 非法字符与保留设备名（`reason="reserved-device-name"`）、C0/DEL/C1 控制字符、`sessions_dir=""` 根锁与合法 `sessionId` 形状防冲突校验，并在 `create_agent_server` 触盘前以 `400 invalid-server-config` 拒绝非法配置；启动期通过 `detect_storage_layout_mismatch` 零写入探测 `sessionsRoot` 内与所选 `layout` 冲突的遗留会话（`'per-session-dir'` 发现非隐藏 `*.jsonl` 或 `'flat'` 发现 `<sid>/journal.jsonl`），一旦错配立即释放卷锁并报 `409 storage-layout-mismatch`；
2. `VolumeLock` 在装配时按平台延迟加载锁实现（POSIX 使用 `fcntl.flock`，Windows 使用 `msvcrt.locking`），显式设置 `os.set_inheritable(fd, False)`（`CLOEXEC`）确保工具子进程绝不继承锁句柄；POSIX 加锁成功后核对 `os.fstat(fd)` 与 `os.stat(lock_path)` 的 `(st_dev, st_ino)`（最多重试 8 次，防并发删除/重建引发过期 inode 脑裂），并由线程锁保护的进程内 canonical realpath 集合（`f"{realpath(dir)}\0{lock_file}"`）跨平台拒绝同进程与符号链接别名重入；按 `session_id` 区分 `409 session-already-open`（含 `details.sessionId`）与 `409 volume-already-open`，支持 `create_dir=False` 杜绝已删会话目录复活；`Session.close()` 与 `AgentServer.close()` 均为单飞幂等且在创建异步关闭任务前同步置 `_closed = True`，通过 `try ... finally` 保证先排空后台任务/在途删除并关闭 `Journal` 再释放会话锁与卷锁；
3. `AgentServer` 在内存中维护基于日志底层文件身份（POSIX `(st_dev, st_ino)`，Windows `st_ino == 0` 时回退 `realpath.casefold()`）的 `_open_by_identity` 与 `_deleting_by_identity` 反查表，在保留 `sessionId` 大小写兼容的前提下阻断大小写不敏感文件系统上的别名双开/误删（已打开别名 `open_session` / `delete_session` 报 `409 session-already-open`，删除中别名报 `409 session-busy`，冷读取 `open_session` / `delete_session` / `fork_session` 发现持久化权威 `session:meta.sessionId != sid` 统一返回 `404 session-not-found`）；
4. `Journal` 以单文件正交键 JSONL 为唯一权威账本，支持显式 `session_id`、`response_artifacts_dir`、`index_dir`、`read_only` 与 `initial_data`：`read_only=True` 严禁 `mkdir`、不打开写句柄、不修尾/截断、不触碰或发布索引目录且 `append()` 报 `503 session-closed`、`close()` 为空操作；写入提交执行 1 MiB 校验与 `write + flush + os.fsync`，失败后置 `faulted` 并拒绝后续写入；
5. `storage/journal_index.py`、`storage/response.py` 与 `records/media.py` 支持显式 `session_id`/`index_dir`/`artifacts_dir`（绝不把 `'per-session-dir'` 的 `journal.jsonl` 误记为 `sessionId="journal"`），在缺少 `os.pread` 时自动回退为二进制 `seek/read`，在 `os.name == "nt"` 时跳过目录与只读句柄 `os.fsync` 并保持文件级 `fsync` + `os.replace` 原子替换，`storage/response.py` 保留推理块可选 `signature`、`redactedData` 与 `encryptedContent`。

#### Scenario: 模拟 Windows I/O 路径下完成卷锁、大响应与派生索引发布
- **WHEN** 在缺少 `os.pread` 或 `os.name == "nt"` 替身环境下运行卷锁争用、派生索引读取与大响应正文落盘
- **THEN** 卷锁通过 `msvcrt.locking` 映射争用为 `409 volume-already-open`，派生索引回退定位读取，大响应跳过目录与只读 `fsync` 并无错误落盘

#### Scenario: session 锁模式下多进程并发操作独立会话并支持无锁历史分叉与持锁原子删除
- **WHEN** 两个独立进程以 `StorageOptions(lock_scope="session", layout="per-session-dir", sessions_dir="", lock_file=".grow.lock", journal_file="events.jsonl")` 共享同一 `data_dir`，进程 A 持有 `S1` 并在第 2 轮活跃运行期间，进程 B 创建 `S2`、尝试打开/删除 `S1`、并对 `S1` 第 1 轮历史安全点 `P1` 执行 `fork_session`
- **THEN** `S1` 与 `S2` 并发无冲突推进，进程 B 对 `S1` 的打开/删除/无 `point_id` 分叉均以 `409 session-already-open` 拒绝，对不存在会话返回 `404` 且零孤儿目录/锁，而指定 `P1` 的 `fork_session` 以单次 `read_bytes()` + `Journal(..., read_only=True)` 无锁零副作用完成并原子移交目标锁，待进程 A 退出或被 `SIGKILL` 终止后进程 B 可立即接管 `S1`

### Requirement: 单事件循环同步提交、多对话树守卫、存储分叉与有界观察流
Python SHALL 在 `server/agent_server.py`、`storage/fork.py`、`session/session.py`、`session/conversation.py`、`session/registry.py`、`session/directive.py`、`session/overrides.py`、`session/timeline.py`、`session/events.py` 与 `observation/watch.py` 中维持无 `await` 的同步状态提交临界区、会话分叉与有界事件扇出：
1. 所有 `ConversationRegistry` 变更均在单批 `Journal.append` 中原子落盘：`conversation_spawn` 阻断模型伪造 `metadata`，并在 `await resolve_spawn_metadata` 前先在 `commit_lock` 内预校验拓扑/委派约束且预占 `_pending_spawn_ids` 与 `_pending_spawn_counts_by_parent`（阻断并发同名 `409 conversation-already-exists` 或 `maxActiveChildren` 超订），`await` 返回后重验会话打开、调用未取消且父对话仍处于发起该调用的活跃 Turn（否则抛 `cancelled` 绝不残留孤儿子对话），返回 `None` 显式剥离继承 `metadata`，未配置钩子默认只读继承父 `metadata`；`create_session` 与 `conversations.create` 在 `profile.task_board` 启用时原子提交 `conv:<cid>:board`（禁用时传入非空 `initial_tasks` 返回 `400 invalid-input`），且 `conv:<cid>:board` 纳入 `rewind_to_safe_point` 分支作用域；
2. `directive()` 支持 `allowAskUser`、`settlePolicy(preset: str | None)` 槽位与多模态 `message`，在联合预检阶段校验预设名存在于 `profile.completion.settlePresets`（否则 `400 invalid-directive`；`preset=None` 显式停用预设与默认 `onBeforeSettle`）、拦截纯文本模型当次图片提交（`400 modality-not-supported`）与越权开启 `allowAskUser`，并通过交换指纹与并发单飞表去重 `requestId`；`post_event()` 复用持久化 `Inbox` 支持 `coalesce_key` 原地合并与单调 `wake`；`cancel_conversation` 与恢复/结算路径统一清理 `pauseReason` 与 `pauseNote`；
3. `AgentServer.fork_session` 与 `storage/fork.py` 原生在存储层校验静默性（省略 `point_id` 时若会话打开忙碌或持久化状态含活跃/`Paused`/未结工作统一抛 `409 session-busy`，在 `lock_scope="session"` 且源会话未由本服务打开时持源锁直至附件复制完成；指定历史 `point_id` 允许在源会话被本服务或其他进程并发运行后续轮次时单次 `read_bytes()` + `Journal(..., read_only=True)` 无锁零副作用切分），沿目标节点父链过滤废弃分支记录与未引用产物，将保留批次重编号为连续 `1..K` 单一未冻结分支，重写 `session:meta.sessionId`、`interaction:*` `sessionId` 及可选新 `metadata`，硬链接/复制并校验所有必选引用 `<sha256>` 附件完整性后经临时文件 + `os.fsync` + `os.replace` 原子落盘，将目标会话锁原子移交返回句柄，并在附件缺失或打开失败时于持锁状态下原子回滚目标产物；`delete_session` 与创建/分叉回滚均通过 `storage/lock.py` 持锁原子 rename 至 `.delete-*`/`.delete-lock-*` 暂存路径后再解锁清理，杜绝解锁后递归删除或误删并发存活锁文件；
4. `WatchStream`（`observation/watch.py`）为每个订阅者维护最多 128 条或 1 MiB 的独立有界队列与 `last_delivered_seq`，首帧立即推送 `snapshot`（含 `pauseNote`、`activeHeadline` 与可选 `taskBoard` 摘要），覆盖含 `task_board` 与 `tools_changed` 在内的 14 类全事件族（`conversation_state` 去重键与负载包含 `pauseNote`），并在慢消费溢出时清空队列抛出 `503 slow-observer`（携带 `lastCommitSeq`）。

#### Scenario: 慢消费者超出有界观察缓冲收到带 lastCommitSeq 的 slow-observer
- **WHEN** 订阅者读取首帧 `snapshot` 后暂停消费导致待交付事件超过 128 条上限
- **THEN** 观察流清空未交付缓冲并抛出 `503 slow-observer` 且 `details.lastCommitSeq` 等于最后已交付事件的 `commitSeq`

### Requirement: 11 相位异步驱动、五车道 TurnScheduler、通用 SettleGate、TaskBoard 与四回调隔离透传
Python SHALL 在 `runtime/execution/`（`turn_driver.py`、`boundary.py`、`sampling.py`、`dispatch.py`、`domain_dispatch.py`、`builtins.py`、`settle.py`、`compaction.py`、`recall.py`、`recovery.py`、`quotas.py`）、`llm/attempt.py`、`runtime/taskboard.py`、`records/task_board.py` 与 `runtime/scheduler/`（`turn_scheduler.py`、`scheduling_turn.py`、`background.py`）实现双平面异步执行与结算治理：
1. `TurnScheduler` 实现五车道分流（`ImmediateControl` 含零并发槽位占用的内置 `task_board`、`SuspendWait`、`ConcurrentPool`、`ExclusiveSerial`、`ExclusiveTerminal`），`tool_approval` 挂起立即释放并发槽位；
2. 向 `ToolContext`、`ApprovalEvaluationContext`、`TurnValidationContext` 与 `TurnSettleContext` 四类宿主回调统一注入深拷贝的 `conversation_metadata` / `conversationMetadata`（支持字典与属性双访问），并向领域工具注入有界 `reportProgress`；
3. `TaskBoard` 按 `Profile.task_board` 渐进式挂载：禁用时零 Schema、零系统提示词、零存储开销；启用时挂载 Layer 4a `runtime/prompts/runtime/task-board.md` 与 `task_board(action="update"|"read")`，将动态状态仅按条件（`initial`、`compacted`、`stale`，支持 `initial/compacted + stale` 合并）作为瞬态 Layer 7 `task_board_notice` 注入尾部以保持 Layers 1–5 100% KV Cache 稳定，执行拓扑可见性（`tree | ancestors | self` 及 `allowCommunication=False` 守卫）并在 `conversation_observe` 零采样暴露摘要；
4. `CompletionGate` 在排空异步工具与活跃直接子对话、完成 `strict` 校验与单 `rev` 有界 `requireCleanOnSettle` 检查后，按 `activeBinding.settlePreset` / `onBeforeSettle` 执行通用结算门控：提供对候选回复可见且保持 KV 前缀一致的 `ctx.probe()`，将 `turnDurationMs` 超时与中断统一绑定 `ctx.signal` 立即中止在途 `probe()`，`continue` 在 `maxSettleBounces` 上限内注入成对 `synthetic: True` `completion_settle_feedback`（绝不伪造 `role: "user"`、绝不提前触发 `turn_completed` 或唤醒父 `observe(wait=True)`），`pause` 进入 `Paused(host_pause)`（保留已接受的 `submit_turn_output` 供 `resume()` 直接重入 `CompletionGate`），`settle` 支持 `normalizedOutput` 并在改写纯文本时安全省略 `TurnRecord.responseRef`；
5. 三维配额与单轮结算弹回计数在暂停恢复后保留已累计值，仅在从 `idle` 开启新 Turn 时归零。

#### Scenario: 非合作慢工具被有界取消并完整配对回执
- **WHEN** 对话执行不响应取消的慢工具期间宿主触发 `cancel` 或 `Session.close()`
- **THEN** 运行时在有界窗口内收敛并写入完整配对的错误回执（已派发非幂等工具标记 `result-unknown` 与 `effectUncertain: true`），绝不悬挂

### Requirement: 非侵入 sideband、实时预算自省、带 focus 选择性压缩与持久化 HITL 通道
Python SHALL 在 `runtime/sideband.py`、`observation/views.py`、`observation/usage.py`、`runtime/context/`（`units.py`、`compaction_plan.py`、`tool_assembly.py`）、`runtime/execution/`（`compaction.py`、`recall.py`）与 `runtime/interaction.py` 落地 Layers 3–5 与 `v0.5.0` 自省控制：
1. `sideband()` 在单次同步快照下捕获闭合边界与 `stagedBackfills`，复用 `lockedTools` 与 `toolChoice: "none"` 保证 KV 前缀一致，并通过 `SidebandCommit` 受控写回；
2. `context()` 与 `context_budget()` 零副作用实时核算窗口预算快照，`ConversationCompactor` 协调后台 0.75、阻塞 0.95 与带可选 `focus`/`model` 的手动压缩（非空 `focus` 抢占在途无焦点后台压缩，`purpose == "compaction"` 默认夹取紧凑输出预算 `min(4096, maxOutputTokens)` 并在 `compacted_context_anchor` 声明 `scope: "replaced_history_only"`）；
3. `InteractionChannel` 将 `ask_user` 与 `tool_approval` 持久化为 `interaction:<id>`，支持非破坏性拉取、`subscribe(replay_pending=True)` 推送、幂等/409 冲突结算、有界超时默认降级与 `SIGKILL` 后显式 `recover()` 续跑。

#### Scenario: 真实 SIGKILL 后显式 recover 恢复未过期与已过期 HITL 交互
- **WHEN** 子进程在 `ask_user` 或 `tool_approval` 挂起期间被 `SIGKILL` 终止，新进程冷打开并显式调用 `recover()`
- **THEN** 冷打开本身零写盘零模型请求，`recover()` 保留未过期交互供继续 `resolve()`（并在批准派发写 `dispatchStarted=True` 前执行第三处原子复核，禁用或指纹变化时零执行落盘 `not-executed` + `tool-disabled`/`tool-changed`），并自动将已过期交互结算为 `expired` 推进默认降级

### Requirement: 动态宿主能力表面、中性 ToolPool、Schema v5、三层覆盖栈与双模式 Sideband
Python SHALL 在 `surface/`（`snapshot.py`、`tool_pool.py`、`skills.py`、`implementation.py`）、`server/surface_update.py`、`server/agent_server.py`、`session/overrides.py`、`runtime/context/`（`request.py`、`tool_assembly.py`、`messages.py`）、`runtime/execution/` 与 `runtime/sideband.py` 实现 `v0.8.0` 动态宿主能力表面与中性 `ToolPool`：
1. `records/conversation.py` 将 `SESSION_SCHEMA_VERSION` 升级为 `5` 并以 `ConversationRecord.toolPool` 取代 `birthTools`；`AgentServer.open_session`、`fork_session` 与未打开 `delete_session` 均在解析任意 `conversation:*` 记录前先调用 `check_session_schema_version`，遇到非 `5` 版本立即抛出 `409 session-schema-unsupported({"found", "supported": 5})`；`surface/implementation.py` 升级描述符至 `version: 5`（纳入 `profile.toolPool`、核心工具 `kind`/`group`/`delivery` 与 `workspaceInstructions`，排除动态 `tool_groups`）；
2. `surface/snapshot.py`、`surface/tool_pool.py` 与 `server/surface_update.py` 维护不可变版本化 `HostSurfaceSnapshot`，严格按 `_update_lock -> 全已打开会话 _commit_lock(按 sessionId 升序)` 加锁，借助 `IN_COMMIT_LOCK_SESSIONS` `contextvars.ContextVar` 在重入 `update_surface` 或 `set_overrides` 时快失败返回 `409 reentrant-surface-update`（而 `sideband.on_complete` 运行于 `_commit_lock` 之外可安全调用）；全分支引用完整性检查拒绝删除在用 Profile（`409 surface-in-use`）或 Model（`409 model-in-use`），解耦闭包刷新与规范等价并经 `ToolLeaseTracker` 排空返回 `retired` Future，仅对更新前已 `compatible == True` 的会话同步推进 `BINDING_KEY`，`refresh_open_session_skills=True` 通过 `surface/skills.py` 两阶段预写 `.skills-<ref>.tmp` + `fsync` 与 `os.replace` 原子切换冻结 `skills.json`；
3. `Session.set_overrides(patch, scope="memory"|"session")` 与 `overrides()`（`session/overrides.py`）构建 `Layer 3 (memory) > Layer 2 (session:overrides 随 rewind/fork/open 演进) > Layer 1 (HostSurfaceSnapshot)` 三层覆盖栈；`server.list_tools`（注册工具，`owner="system"` 返回 `[]`）与 `session.list_tools`（挂载系统工具 + 全量注册工具六态解析、`overrideScope`、`admitted`）提供确定性枚举；
4. `runtime/context/tool_assembly.py` 严格按四段固定序（非延迟核心 -> 固定内置系统 -> `eager` 动态组 -> Journal 物理 `commitSeq` 准入延迟）装配出站 `tools`，`discovery="always"` 恒定挂载 `search_tools`、`read_artifact` 与常量 `<deferred_tools>` 保持异步 MCP 到达前后前缀逐字节恒定，活跃后台任务保活 `background_task`；
5. `runtime/context/request.py` 与 `runtime/execution/` 共用 `collect_layer7_notices` / `append_layer7_notices`（有序 `[task_board_notice, tool_changes_notice]`，`<= 2048` 字节条目边界截断），在 Turn Start 锁定核心表面、在每次 `BoundaryCommit` 组合最新动态组并持久化 `purpose="turn"` 冻结请求的 `announcedToolPool` 与 `toolFingerprints`；`CallRecord.toolFingerprint` 取自冻结请求并在审批前、正常/审批派发 `commit_lock` 内与崩溃恢复批准 `commit_lock` 内执行三处统一原子复核；`WatchStream` 按对话发出第 14 类瞬态 `tools_changed` 事件；
6. `runtime/sideband.py`、`runtime/execution/compaction.py` 与 `runtime/context/messages.py` 支持 `tools_mode="inherit"|"disabled"`：`"disabled"` 省略出站 `tools`/`toolChoice`、剔除工具 Schema 预算并通过 `fold_tool_history_to_text` 将历史 `assistant.toolCalls` 与 `role: "tool"` 回执折叠为纯文本块，保障三协议适配器零 `tool_calls`/`function_call`/`tool_use`/`tool_result` 残留。

#### Scenario: 热更新闭包刷新、三层覆盖与双模式 sideband 协同运行
- **WHEN** 宿主并发 `update_surface` 注入多个动态 MCP 工具组、以同 Schema 新闭包重连旧组、在会话内分别以 `memory`/`session` 作用域覆盖开关并调用 `probe(tools_mode="disabled")`
- **THEN** 并发更新零丢失，同 Schema 重连返回 `changed=False` 且在途旧调用结束后 `retired` 完成、后续调用执行新闭包，三层覆盖按 `memory > session > server` 解析并随 `rewind`/`fork_session` 精确演进，`tools_mode="disabled"` 省略工具声明且三协议无工具调用块残留
