# native-runtime Specification

## Purpose

规定 Solaris Python SDK 的原生实现约束：包导出面、`asyncio` 单事件循环与无 `await` 同步提交段、内置三模型协议与多模态附件存储引擎、跨平台卷锁/派生索引、有界观察流、错误映射、可选依赖边界以及 Layers 1–5 与 `v0.5.0` 各能力在 `python/src/solaris_agent/` 内的模块落点。共同功能、公开语义、幂等、停止、冻结请求、旁路采样、选择性压缩、多模态图片、有界 `WatchStream`、HITL 交互与崩溃恢复语义由根 OpenSpec 规定；本规格仅说明 Python 如何兑现它们，链接[根共享规格](../../../../openspec/specs/)，不复制共同行为条款。

本规格按语言分层引用：[multilanguage-sdk](../../../../openspec/specs/multilanguage-sdk/spec.md)、[conversation-runtime](../../../../openspec/specs/conversation-runtime/spec.md)、[async-execution-engine](../../../../openspec/specs/async-execution-engine/spec.md)、[sideband-and-collaboration](../../../../openspec/specs/sideband-and-collaboration/spec.md)、[context-compaction](../../../../openspec/specs/context-compaction/spec.md)、[human-interaction](../../../../openspec/specs/human-interaction/spec.md)、[session-service](../../../../openspec/specs/session-service/spec.md)、[session-configuration](../../../../openspec/specs/session-configuration/spec.md)、[tool-conversations](../../../../openspec/specs/tool-conversations/spec.md)、[timeline-branches](../../../../openspec/specs/timeline-branches/spec.md)、[model-catalog](../../../../openspec/specs/model-catalog/spec.md)、[usage-statistics](../../../../openspec/specs/usage-statistics/spec.md) 与 [conversation-delegation](../../../../openspec/specs/conversation-delegation/spec.md)。

实现位于 `python/src/solaris_agent/`（src 布局，公开包入口 `solaris_agent`），仅交付进程内 SDK；参考 HTTP 入口位于 `python/examples/http_server.py`，不进入核心包依赖。

## Requirements

### Requirement: 公开包入口与服务装配边界
Python SHALL 通过 `src/solaris_agent/__init__.py` 统一导出声明工厂（`define_profile`、`define_tool`、`define_mcp_tools`）、服务入口（`create_agent_server`、`AgentServer`、`Session`、`ConversationHandle`、`ConversationRegistry`、`InteractionChannel`、`WatchStream`）及错误与时钟类型（`ServiceError`、`ModelError`、`SystemClock`、`clock`、`use_clock`），不暴露 `storage/` 内部实现类，且核心 `pyproject.toml` `dependencies` 保持零必选第三方依赖（`mcp` 与 `aiohttp` 仅作为 optional-dependencies 按需安装）。`create_agent_server` 默认挂载 `llm/default_protocol.py` 中的 `DefaultProtocol`，按 `provider.type` 路由至 `ChatCompletions`、`OpenAIResponses` 或 `AnthropicMessages`。

#### Scenario: 无可选依赖环境下消费公开包入口
- **WHEN** 宿主在源码目录外安装核心 wheel 且未安装 `mcp` 或 `aiohttp` extra
- **THEN** 公开包导入、会话创建、多轮工具执行、压缩、有界 `watch` 与 HITL 交互均正常工作且不引入内部 storage 符号

### Requirement: 内置三模型协议适配与多模态内容寻址存储
Python SHALL 在 `definitions/provider.py`、`llm/` 与 `records/media.py` 兑现多协议与多模态契约：
1. `validate_provider` 校验 `chat-completions`、`openai-responses`、`anthropic-messages` 三种协议及各自专属 `outputLimitField`，校验模型 `inputModalities` 与含 `max` 在内的 `thinkingBudgets`，且 `model_binding_hash` 对未声明新字段的默认 `chat-completions` 条目保持与 `0.4.0` 逐字节一致；
2. `llm/chat_completions.py` 对含图 `role: "tool"` 回执原位追加确定性图片占位说明而绝不伪造 `role: "user"`；`llm/openai_responses.py` 实现无状态 `store: False` 流式适配（含严格非空同源 `<providerId>/<modelId>` 绑定的 `encrypted_content` 推理透传、`sideband` 锁定 `tools` + `tool_choice: "none"` 与五维 `Usage`）；`llm/anthropic_messages.py` 保证 `messages[0].role == "user"`，实现自动不超过 4 个 `cache_control: {"type": "ephemeral"}` 断点、统一 `thinking.budget_tokens` 钳位（`max_tokens >= 2048` 保留 `1024` 输出裕度）、尾部存在无签名 `assistant` 步时自动省略 `thinking`、严格非空同源 `signature`/`redactedData` 保留及总量 `Usage.input` 归一化；
3. `records/media.py` 严格限定图片输入唯一规范形态 `{"type", "mediaType", "data"}` 并校验 PNG/JPEG/WebP/GIF 魔数与非零像素尺寸（`<= 20 MiB`，拒绝外链 URL、`data:` 前缀、别名键及 `0x0` 尺寸），将 `> 8192` 字节图片先经临时文件、`fsync` 与 `os.replace` 原子写入 `<session>.artifacts/<sha256>.bin` 后再提交日志引用，`core/tool/projection.py` 对 `to_model_parts` 文本块同样执行 `MAX_MODEL_TOOL_RECEIPT_CHARS` 有界截断，并在 `estimate_input_tokens` 中采用视觉瓦片公式估算 Token。

#### Scenario: 大尺寸多模态图片原子落盘与切换纯文本模型降级
- **WHEN** 视觉模型对话通过 `Directive` 或工具 `to_model_parts` 写入 `> 8 KiB` PNG 图片并随后切换至纯文本模型
- **THEN** 原始字节原子保存为 `.artifacts/<sha256>.bin` 且日志仅存 `artifactRef`，切换纯文本模型后出站消息自动替换为 `[Image omitted: ...]` 占位符而原图引用完好保留

### Requirement: 跨平台存储卷锁与单文件原子日志
Python SHALL 在 `storage/lock.py`、`storage/journal.py`、`storage/response.py` 与 `storage/journal_index.py` 实现持久化底层：
1. `VolumeLock` 在装配时按平台延迟加载锁实现（POSIX 使用 `fcntl.flock`，Windows 使用 `msvcrt.locking`），避免模块导入期因缺失 `fcntl` 失败，并显式设置 `os.set_inheritable(fd, False)`（`CLOEXEC`）确保工具子进程绝不继承卷锁句柄，`AgentServer.close()` 先完整排空所有打开会话的调度器、后台任务与压缩器并关闭持久日志后最后释放卷锁；
2. `Journal` 以单文件正交键 JSONL 为唯一权威账本，每次提交执行 1 MiB 校验与 `write + flush + os.fsync`，失败后置 `faulted` 并拒绝后续写入；
3. `storage/journal_index.py`、`storage/response.py` 与 `records/media.py` 在缺少 `os.pread` 时自动回退为二进制 `seek/read`，在 `os.name == "nt"` 时跳过目录与只读句柄 `os.fsync` 并保持文件级 `fsync` + `os.replace` 原子替换，`storage/response.py` 保留推理块可选 `signature`、`redactedData` 与 `encryptedContent`。

#### Scenario: 模拟 Windows I/O 路径下完成卷锁、大响应与派生索引发布
- **WHEN** 在缺少 `os.pread` 或 `os.name == "nt"` 替身环境下运行卷锁争用、派生索引读取与大响应正文落盘
- **THEN** 卷锁通过 `msvcrt.locking` 映射争用为 `409 volume-already-open`，派生索引回退定位读取，大响应跳过目录与只读 `fsync` 并无错误落盘

### Requirement: 单事件循环同步提交、多对话树守卫与有界观察流
Python SHALL 在 `session/session.py`、`session/registry.py`、`session/directive.py`、`session/timeline_commit.py` 与 `session/watch.py` 中维持无 `await` 的同步状态提交临界区与有界事件扇出：
1. 所有 `ConversationRegistry` 变更（`conversation_spawn` 只读继承父对话宿主 `metadata` 且阻断模型伪造、`set_foreground`、`reparent` 四项原子预检、`birthTools` 冻结、`maxActiveChildren`/`maxDepth`/`remainingDepth` 守卫与宿主 `<= 16 KiB` 自定义隔离 `metadata` 持久化）均在单批 `Journal.append` 中原子落盘；
2. `directive()` 支持单调受限于 `profile.humanInteraction.allowAskUser` 的 `allowAskUser` 槽位与多模态 `message`，在联合预检阶段拦截纯文本模型当次图片提交（`400 modality-not-supported`）与越权开启 `allowAskUser`（`400 invalid-directive`），并通过交换指纹与并发单飞表去重 `requestId`；`post_event()` 校验 `artifact_refs` 格式与同会话可达性（支持目标对话经 `read_artifact` 读取），复用持久化 `Inbox` 支持 `coalesce_key` 原地合并与单调 `wake`（`wake="never"` 绝不误唤醒 `conversation_observe(wait=True)` 或活跃步边界，严格保护 `Paused` 与在途 `ask_user`）并在 `BoundaryCommit` 第 1 步物化为 `synthetic: True` `conversation_inbox_delivery`；
3. `WatchStream` 为每个订阅者维护最多 128 条或 1 MiB 的独立有界队列与 `last_delivered_seq`，首帧立即推送 `snapshot`，覆盖 12 类全事件族，并在慢消费溢出时清空队列抛出 `503 slow-observer`（携带 `lastCommitSeq`）。

#### Scenario: 慢消费者超出有界观察缓冲收到带 lastCommitSeq 的 slow-observer
- **WHEN** 订阅者读取首帧 `snapshot` 后暂停消费导致待交付事件超过 128 条上限
- **THEN** 观察流清空未交付缓冲并抛出 `503 slow-observer` 且 `details.lastCommitSeq` 等于最后已交付事件的 `commitSeq`

### Requirement: 11 相位异步驱动、五车道 TurnScheduler 与工具上下文隔离透传
Python SHALL 在 `core/execution/turn_driver.py`、`core/execution/quotas.py`、`core/tool/turn_scheduler.py`、`core/tool/scheduling_turn.py` 与 `core/tool/background.py` 实现双平面异步执行：
1. `TurnScheduler` 实现五车道分流（`ImmediateControl`、`SuspendWait`、`ConcurrentPool`、`ExclusiveSerial`、`ExclusiveTerminal`），`SuspendWait` 零并发槽位占用，`tool_approval` 挂起立即释放并发槽位；
2. 向所有领域工具注入 `reportProgress`（截断至 512 字符并实时推送 `tool_progress`）与只读克隆的对话隔离元数据 `conversation_metadata` / `conversationMetadata`；
3. 三维配额（单轮软预算按轮归零、单步流与工具看门狗含 `heartbeat()`、会话总 Token 水位触发 `paused(quota_paused)`）在暂停恢复后保留已累计计数。

#### Scenario: 非合作慢工具被有界取消并完整配对回执
- **WHEN** 对话执行不响应取消的慢工具期间宿主触发 `cancel` 或 `Session.close()`
- **THEN** 运行时在有界窗口内收敛并写入完整配对的错误回执（已派发非幂等工具标记 `result-unknown` 与 `effectUncertain: true`），绝不悬挂

### Requirement: 非侵入 sideband、实时预算自省、带 focus 选择性压缩与持久化 HITL 通道
Python SHALL 在 `core/sideband/`、`core/surface/views.py`、`core/context/units.py`、`core/context/compaction_plan.py`、`core/execution/compaction.py` 与 `session/interactions.py` 落地 Layers 3–5 与 `v0.5.0` 自省控制：
1. `sideband()` 在单次同步快照下捕获闭合边界与 `stagedBackfills`，复用 `lockedTools` 与 `toolChoice: "none"` 保证 KV 前缀一致，并通过 `SidebandCommit` 受控写回；
2. `context()` 与 `context_budget()` 零副作用实时核算窗口预算快照，`ConversationCompactor` 协调后台 0.75、阻塞 0.95 与带可选 `focus`/`model` 的手动压缩（非空 `focus` 抢占在途无焦点后台压缩，`purpose == "compaction"` 默认夹取紧凑输出预算 `min(4096, maxOutputTokens)` 并在 `compacted_context_anchor` 声明 `scope: "replaced_history_only"`）；
3. `InteractionChannel` 将 `ask_user` 与 `tool_approval` 持久化为 `interaction:<id>`，支持非破坏性拉取、`subscribe(replay_pending=True)` 推送、幂等/409 冲突结算、有界超时默认降级与 `SIGKILL` 后显式 `recover()` 续跑。

#### Scenario: 真实 SIGKILL 后显式 recover 恢复未过期与已过期 HITL 交互
- **WHEN** 子进程在 `ask_user` 或 `tool_approval` 挂起期间被 `SIGKILL` 终止，新进程冷打开并显式调用 `recover()`
- **THEN** 冷打开本身零写盘零模型请求，`recover()` 保留未过期交互供继续 `resolve()`，并自动将已过期交互结算为 `expired` 推进默认降级
