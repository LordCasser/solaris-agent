# `test/` — TypeScript 测试套件

本目录包含 Solaris Agent TypeScript 统一 Conversation 运行时（Layers 1–5）的单元测试、集成契约测试、对抗边界测试与真实子进程 `SIGKILL` 崩溃恢复测试，基于 Node.js >= 24 内置测试运行器（`node:test`）构建。

## 运行方式

```sh
cd typescript
PATH=/opt/homebrew/bin:$PATH npm test
```

单独运行某一测试文件：

```sh
cd typescript
PATH=/opt/homebrew/bin:$PATH npm run build
PATH=/opt/homebrew/bin:$PATH node --test dist/test/<name>.test.js
```

测试默认通过 [fakes.ts](fakes.ts) 注入可控的内存模型协议（`MockProtocol`）与临时数据卷目录，不依赖外部网络或真实 LLM 密钥；进程级互斥锁与崩溃恢复测试通过启动 [fixtures/](fixtures/README.md) 下的真实子进程并发送 `SIGKILL` 验证。

## 测试文件分类索引

### 1. 基础支撑、存储、响应去重与线协议

| 文件 | 覆盖范围 |
|---|---|
| [fakes.ts](fakes.ts) | 共享测试夹具：`MockProtocol`、快速 Profile/Server 工厂与临时目录清理辅助函数 |
| [skeleton.test.ts](skeleton.test.ts) | 包根导出面（`createAgentServer`/`defineProfile`/`defineTool`/`defineMcpTools`）与基础装配校验 |
| [provider-baseurl-contract.test.ts](provider-baseurl-contract.test.ts) | Provider `baseUrl` / `endpoint.url` 严格 URL 校验、拒绝异常字符及协议拼接不变量 |
| [json-persist.test.ts](json-persist.test.ts) | JSON 可持久化边界与规范序列化校验 |
| [journal-first-commit.test.ts](journal-first-commit.test.ts)、[journal-read-index.test.ts](journal-read-index.test.ts)、[journal-snapshot.test.ts](journal-snapshot.test.ts)、[journal-surrogate.test.ts](journal-surrogate.test.ts)、[journal-versions.test.ts](journal-versions.test.ts) | JSONL `Journal` 首次提交、内存批次/版本读索引、独立快照与孤立代理对边界 |
| [response-codec.test.ts](response-codec.test.ts) | 模型响应 `blocks` 内联与 `.artifacts/<sha256>.json` 去重编码、`conv:<cid>:msg:<seq>` 引用校验及损坏拒绝 |
| [timeline-records.test.ts](timeline-records.test.ts) | 分支节点、分支头、安全点与当前分支指针的重放完整性校验 |
| [non-sse-response.test.ts](non-sse-response.test.ts)、[stream-delta-shape.test.ts](stream-delta-shape.test.ts)、[stream-error-frame.test.ts](stream-error-frame.test.ts) | Chat Completions 非 SSE 响应拒绝、流式增量形状与流内 `error` 帧分类 |

### 2. Layer 1 — 统一 Conversation 核心、Profile 与三维配额

| 文件 | 覆盖范围 |
|---|---|
| [conversation-registry.test.ts](conversation-registry.test.ts) | `ConversationRegistry` 根/子对话初始化、`setForeground`、`reparent` 四不变量（非关闭、无环、深度双重边界、活跃槽位与 `toolPool` 不放宽且 `locked` 永不变 `dynamic`）以及 `ephemeral` 自动关闭释放槽位 |
| [profile-completion-policy.test.ts](profile-completion-policy.test.ts) | `CompletionPolicy` 三模式（`open` / `strict` / `collaborative`）、`submit_turn_output` 独占批次校验、宿主 `validate(candidate, ctx)` 拒绝原地回执纠偏与 KV 前缀稳定 |
| [tool-usage-prompts.test.ts](tool-usage-prompts.test.ts) | Layer 4a 内置能力提示词同源装配（未启用功能零残留）与 Layer 4b `activeBinding.tools` 确定性序 `usagePrompt` 注入 |
| [three-tier-quotas.test.ts](three-tier-quotas.test.ts) | Tier 1 单轮软预算回到 `idle` 自动归零、Tier 2 `streamIdleTimeoutMs` / `toolExecutionTimeoutMs` + `heartbeat()` 看门狗、Tier 3 `maxSessionTokens` 触发 `Paused(quota_paused)` 与 `updateLimits` 恢复 |

### 3. Layer 2 — 五车道异步 ToolScheduler 与正交 Directive

| 文件 | 覆盖范围 |
|---|---|
| [turn-scheduler.test.ts](turn-scheduler.test.ts)、[async-tool-scheduling.test.ts](async-tool-scheduling.test.ts) | 单一自动重叠五车道 `TurnScheduler`、同批并行重叠、宿主 `queue_id`/`force_serial` 零冲突透传、`serialTools` 互斥及迟到结果 `tool_scheduling_results` 交付 |
| [tool-scheduling-schema.test.ts](tool-scheduling-schema.test.ts)、[scheduling-prompt.test.ts](scheduling-prompt.test.ts)、[scheduled-prepared.test.ts](scheduled-prepared.test.ts) | 零注入恒等 Schema 透传、`scheduling/base.md` 渲染与字节预算、冻结参数快照与调度记录还原 |
| [background-arguments.test.ts](background-arguments.test.ts)、[background-control-wait.test.ts](background-control-wait.test.ts)、[tool-background-lifecycle.test.ts](tool-background-lifecycle.test.ts) | `background_task` 控制参数解析、事件驱动等待循环与后台任务名额/交接/取消/宽限生命周期 |
| [directive-state-machine.test.ts](directive-state-machine.test.ts) | 正交 `Directive = Control × BehaviorSet`：`followUp`/`steer`/`interrupt`/`cancel`、空行为集 `interrupt([])` 驻留 `Paused`、同槽冲突校验、无序组合归约与 `requestId` 幂等重放 |

### 4. Layer 3 — 非侵入 `sideband` 与成对合成跨对话协作

| 文件 | 覆盖范围 |
|---|---|
| [conversation-sideband-kv-cache.test.ts](conversation-sideband-kv-cache.test.ts) | `conversation.sideband` 与 `conversation.probe` 复用 `lockedTools` + `tool_choice: 'none'` 保持 Prefix KV Cache 逐字节一致、单轮步数配额豁免及 `SidebandCommit` 单次封口防逃逸 |
| [synthetic-reasoning-wire.test.ts](synthetic-reasoning-wire.test.ts) | `synthetic: true` 助手工具调用在 Chat Completions 线协议自动附带 `reasoning_content: ""`、剥离内部标记且豁免 `maxTurnToolCalls` |
| [collaboration-ask-send-observe.test.ts](collaboration-ask-send-observe.test.ts) | `conversation_spawn` + `conversation_ask` 双端留痕（连续两次可见）、`conversation_send` 四态零丢弃自动唤醒与合成收件箱、`conversation_observe` 同步环路检测（`deadlock-detected`）及严格后代 `conversation_cancel`（`not-descendant`） |

### 5. Layer 4 — 闭合单元寻址与选择性跨度压缩

| 文件 | 覆盖范围 |
|---|---|
| [context-units-and-plan-validation.test.ts](context-units-and-plan-validation.test.ts) | `deriveContextUnits` 闭合单元边界划分（绑定完整工具批次、排除开放尾调用）与 `validateAndMaterializePlan` 连续完整分区 + 净 Token 缩减严格校验 |
| [async-compaction-tail-splice.test.ts](async-compaction-tail-splice.test.ts) | 75% 软水位后台异步单飞压缩、`CompactionView + RawTail` 并发尾拼接零丢失、0 模型调用 `[startUnitId, endUnitId]` `recall_context` 精读及后台压缩失败故障隔离 |
| [compaction-single-flight-upgrade.test.ts](compaction-single-flight-upgrade.test.ts) | 后台压缩在途时触发 95% `BlockingCompact` 直接等待复用单飞作业，不重复发起压缩请求 |
| [rewind-compaction-inheritance.test.ts](rewind-compaction-inheritance.test.ts) | `timeline.rewind` 分支回退时对 `CompactionView` 的覆盖范围继承与越界回退隔离 |

### 6. Layer 5 — 持久化 HITL 通道与真实 `SIGKILL` 崩溃恢复

| 文件 | 覆盖范围 |
|---|---|
| [interaction-channel-pending-queue.test.ts](interaction-channel-pending-queue.test.ts) | `session.interactions` 非破坏性 `listPending`/`get`、带 `replayPending` 的推流订阅、跨重启零丢单、同载荷幂等 `resolve` 与异载荷 `409 interaction-already-settled` |
| [ask-user-and-timeout.test.ts](ask-user-and-timeout.test.ts) | `ask_user` 零槽位 `SuspendWait`（`maxConcurrentTools=1` 不阻塞同批工具）、等待期间暂停 `turnDurationMs` 计时及默认超时非错误降级回执 |
| [tool-approval-slot-release-and-timeout.test.ts](tool-approval-slot-release-and-timeout.test.ts) | `tool_approval` 进入审批前写入 `pending` 并立即归还并发槽位让同批工具执行、获批后重新入池执行、拒绝/超时零执行与迟到 `resolve` 返回 `409` |
| [crash-recovery-sigkill.test.ts](crash-recovery-sigkill.test.ts) | 真实子进程 `SIGKILL` 崩溃恢复（7 项）：覆盖普通非幂等工具中途 `SIGKILL` + 删除 `.index/`、`tool_approval` 离线过期结算、未过期 `ask_user` 重启续跑、未过期 `tool_approval` 批准/拒批/重武装在线超时续跑，以及单批原子 `Directive` + `reparent` 崩溃恢复 |
| [adversarial-layer-1-2.test.ts](adversarial-layer-1-2.test.ts) | Layers 1–2 对抗回归测试：覆盖 `toolPool` 交集、`idle` 子对话占位 `maxActiveChildren`、`strict` 零伪造 `user`、`stop: 'length'` 持久化、`reparent` 深度单调、`implementationHash` / `rebind` CAS / `deleteSession`、`rewind` CAS & `operationId`、三维配额与 `Paused` 计数保持、`followUp` 不提前注入、`attachSchedulingHistory`、并发 `Directive` 单飞原子幂等、纯配置 `steer` 不误唤醒、>1 MiB / >64 KiB 参数、`interrupt` 中断 `BlockingCompact` 与 `cancel(cascadeChildren: false)` |
| [adversarial-layer-3-4-5.test.ts](adversarial-layer-3-4-5.test.ts) | Layers 3–5 对抗回归测试：覆盖 `toolScheduling` + 非结构化工具错误 KV 前缀逐字节一致、自问自发拒绝、已关闭临时子对话只读 `ask`、3 节点混合检环、`onComplete` 无死锁、`sideband` 模型白名单、跨对话 `artifactRef` 权限边界、2 代递进压缩单调单元 ID + 零中段 `role: 'system'` + 子单元精确召回、`BlockingCompact` 优雅降级、同期 `onInteraction`、`toolScheduling` + `tool_approval` 不误发 `queued` ACK、Profile 级 `approvalPolicy` 覆盖、`interactions.subscribe()` 终态广播与 `cancel` 单批原子 `commitSeq` |
| [v0-5-0-protocols-multimodal-and-watch.test.ts](v0-5-0-protocols-multimodal-and-watch.test.ts) | v0.5.0 全量集成与边界测试：受控本地 HTTP SSE 验证 `openai-responses`（`store: false`、`sideband` 锁定 `tools` + `tool_choice: 'none'`、五维 `Usage`）与 `anthropic-messages`（`<= 4` 断点 `cache_control`、`responseFormat` 第 2 未缓存 `system` 块、总量 `Usage.input` 归一化、同模型签名回传与跨模型/跨网关不透明签名自动剥离）；多模态 `<= 8 KiB` 内联与 `> 8 KiB` `<artifacts>/<sha256>.bin` 原子落盘、`toModelParts`、视觉瓦片 Token 估值、`400 modality-not-supported` 预检与历史纯文本占位降级；全套 `watch` 事件族与 `503 slow-observer(lastCommitSeq)` 重连恢复；`Conversation.metadata` / `ToolContext.conversationMetadata`、宿主 `postEvent`（`coalesceKey` 原地合并、三态 `wake`、`Paused`/`ask_user` 保护、`409 target-closed`）；`compact({ focus })` 抢占后台压缩 + 紧凑 `maxOutputTokens <= 4096` + `scope: 'replaced_history_only'`；以及 `VolumeLock` `O_CLOEXEC` 存活子进程不继承与 `server.close()` 完整排空重开 |
| [v0-6-0-settle-gate-task-board-and-fork.test.ts](v0-6-0-settle-gate-task-board-and-fork.test.ts) | v0.6.0 全量集成与对抗测试：全模式 `onBeforeSettle` + `ctx.probe()` 同轮续跑（零伪造 `role: 'user'`、绝不误唤醒父 `conversation_observe(wait=true)`）、`settlePresets` 与 `Directive` `settlePolicy` 动态热切、`Paused(host_pause)`、可选 `TaskBoard`（默认 `visibility: 'tree'`、`initialTasks`、零槽位 `task_board`、100% Prefix KV Cache 保护、第 7 层过期轻推与跨压缩恢复、`requireCleanOnSettle`、13 事件 `WatchStream` 与 `rewind`）、`resolveSpawn` 动态子对话隔离 + 四回调 `conversationMetadata` 一致透传，以及存储层原生 `AgentServer.forkSession` |
| [v0-7-0-storage-layout-and-session-locks.test.ts](v0-7-0-storage-layout-and-session-locks.test.ts) | v0.7.0 声明式存储布局、中性锁文件名与会话级排他锁测试：验证默认中性 `.lock` 与内聚 `'per-session-dir'` 布局（显式索引 `sessionId`、统一 `artifacts/`、符号链接别名互斥）、自定义 `sessionsDir`（含空串与嵌套）/ `lockFile` / `journalFile` 及 `'flat'` 兼容布局、30 项非法 `storage` 配置 `400 invalid-server-config` 同步零触盘拒绝，以及真实多进程 `lockScope: 'session'` 并发会话、同会话 `409 session-already-open` 拦截、跨进程活跃源历史安全点零锁 `forkSession(pointId)`（不截断 torn tail）、原子 `deleteSession` + 同 ID 重建与 `SIGKILL` 锁回收 |
| [v0-8-0-dynamic-surface-and-tool-pool.test.ts](v0-8-0-dynamic-surface-and-tool-pool.test.ts) | v0.8.0 动态宿主表面、中性 `ToolPool` 与三层覆盖对抗回归测试（16 项）：覆盖工具元数据分类与核心/动态分区、`updateSurface` 保留启动 `mcpSources`、全分支 `409 surface-in-use`/`409 model-in-use`（冷打开不兼容会话不阻塞无关热更新）、`baseUrl` Provider 的 `endpoint.headers`/`query` 与 `outputLimitField` 规范变更检测、闭包静默热替换 + `retired` 租约排空、两阶段 `refreshOpenSessionSkills`、仅对已兼容会话推进 `BINDING_KEY`、`CommitMutex` `AsyncLocalStorage` 重入拦截（`409 reentrant-surface-update`）及 `sideband.onComplete` 锁外自由更新、Schema v6 零触盘首行拦截 `409 session-schema-unsupported`、中性 `ToolPool` + 委派收敛 + `reparent` 单调、三层覆盖栈 + 6 态 `listTools` + 4 段出站序 + `discovery: 'always'` + `background_task` 保活、轮次核心固定与动态热生效、Layer 7 `[task_board_notice, tool_changes_notice]` 组合与 Anthropic BP3 / Extended Thinking 兼容、三点原子派发前重检、第 14 类 `tools_changed` 事件与 `sideband.toolsMode: 'disabled'` 历史折叠三协议无 400 |
| [v0-9-0-agent-skills-and-spawn-resolution.test.ts](v0-9-0-agent-skills-and-spawn-resolution.test.ts) | v0.9.0 标准化 Agent Skills、统一 `resolveSpawn`、保 KV Cache 渐进披露、统一终态 `read_artifact` 与纯结构指纹 v6 全量验收与对抗测试（T1–T9 + Review R1-1..R1-6）：覆盖零依赖 `parseSkillMarkdown`（BOM/CRLF/块标量内缩进 `---`/引号感知流式 `{}`/`[]` 含 `#`/Tab 缩进拦截/1 级 `metadata`/括号感知 `allowed-tools`/Unicode `name`/`lenient` vs `strict`）、`parseSkillDir`/`discoverSkills`（精确大小写 `"SKILL.md"`、符号链接防护、零预读资源分类截断、多根与去重策略）、`HostSurface.skills`/`listSkills`/`Profile.knowledge` 与 `.skill-blobs` 布局/锁冲突、卷级 CAS `.skill-blobs/` 与轻量 `skills.json` v2（0 技能省略、损坏/篡改/符号链接 `503`、增量物化保留已冻结版本、`forkSession`/`deleteSession`、全分支含排队指令 `409 skill-in-use`、Turn-Start `pinnedSkillSnapshot` 与轮中 `steer`/`interrupt` 交集守卫）、`resolveSpawn` 两阶段短锁（取消竞态、锁外安全 `updateSurface`、Phase-2 实时复核、`inheritSkills`、对称出生与 `resolveSpawnMetadata` 拒绝）、保 KV Cache `load_skill`（20 KiB + `toolScheduling`、44 KiB 溢出 + `resourcesTruncated` + Emoji/9 KiB `compatibility` UTF-8 边界无条件 `<= 8192` 截断 + `read_artifact` 逐字节还原）与非静默两阶段披露（`<available_skills mode="search" total="N">` + `search_skills`）、统一终态 `read_artifact`（`limit` 限幅、多字节 `limit=1..3` 单码点推进、高转义 `<= 8192` JSON 硬封顶、已归属裸 `<64-hex>` 缺失/篡改返回 `503 artifact-unavailable`、`forkSession` 字面 `p1.`、`toModelParts` `"\n"` 拼接续读与 `hasOwnPersistedArtifacts` 保活挂载）、纯结构 `implementation_hash` v6（软变更零 409、`M1<->M2` / `spawn` / `rewind` 离线漂移防洗白、引用完整性诊断与精确 `rebind()` 错误码）及预中止 `raceWithAbort` 零未处理拒绝 |
| [v0-10-0-lazy-open-and-indexed-reads.test.ts](v0-10-0-lazy-open-and-indexed-reads.test.ts) | v0.10.0 O(working_set) 惰性前缀冷开、索引化分页与摘要读路径、非阻塞异步服务与无锁只读检视全量对抗与性能契约测试（T1–T11 + Review R1–R8） |
| [v0-11-0-live-skill-loader-metadata-and-trajectory-reads.test.ts](v0-11-0-live-skill-loader-metadata-and-trajectory-reads.test.ts) | v0.11.0 统一实时内存 `SkillLoader`、零 `.skill-blobs/`/`skills.json`、`Session.updateMetadata` 与完整只读轨迹闭环全量验收与对抗回归测试（T1–T5 + Review R1-1..R1-3）：覆盖 `SkillLoader` 多根顺序/`transform`/`staticSkills` 构造期深拷贝/`onDuplicate`/`discoverOptions` 预检与受界资源遍历/`lenient` vs `strict`/剥离宿主路径/只读 API 严格 `isValidSkillPrefixFilter`/单飞合并 `reload()`/`CommitMutex` 内重入 409 防死锁与 sink 失败快照原子性/无锁 `onReload` 重入/零依赖去抖 `lstat` 资源监听与残缺 `SKILL.md` 韧性/1-to-1 延迟绑定与启动失败不误绑/`409 skill-loader-managed`/`server.close()` 与 `loader.close()` 独立关闭语义；第 15 类 `skills_changed` 事件（覆盖 `skills` 与 `profiles` 热更新、未关闭对话含 `ephemeral`、静音无关与已关闭对话）、Turn-Start 固定快照、严格交集 `load_skill` 修复、显式技能错误码区分、排队指令删技后平滑降级及双布局历史 `skills.json` 兼容清理；`Session.updateMetadata` 顶层 Merge-Patch/嵌套 `null` 保留/删空返回 `undefined`/16 KiB 上限/空变更零落盘/`touchUpdatedAt`/零 `WatchEvent`/隔离 `Conversation.metadata`/活跃轮次与漂移态可用/`Session.view()`/`listSessionSummaries()` 暖尾冷一致/`rewind()` 保留与 `forkSession` 一致性；`branches()`（多分支排序与暖索引 0 正文 `pread`）、`turns(opts)`（目标分支前台与 `404`）、`toolFacts(opts)`、`readArtifact(ref, opts)`（`.json`/`.bin`/`p1.`/`resultBody`/`preparedRef`/内联图片 `404`/未提交排队附件 `404`/孤儿与跨分支 `404`/防符号链接与切片前整文件 SHA-256 `503`/双布局暖冷等价/非时间线会计提交区间规则）及索引 v3 自动升级重建 v4 |
| [v0-11-1-openai-responses-reasoning-and-synthetic.test.ts](v0-11-1-openai-responses-reasoning-and-synthetic.test.ts) | v0.11.1 `ContentBlock(type: 'reasoning')` 白名单（`reasoningFormat`/`reasoningSummary`、`SESSION_SCHEMA_VERSION = 6`）、L4 `providerRequest` 与 L2 协议跨模型/跨网关来源剥离、无损 `openai-responses` DeepSeek 风格 `reasoning_text`（有/无 `encrypted_content`、混合 `summary`+`content` 及非 delta `.done`/`response.completed` 回退提取）与官方 `summary_text` + `encrypted_content` 往返、D2（`include: ['reasoning.encrypted_content']` 与 `effort: 'none'`）、Layer 7（`task_board_notice`/`tool_changes_notice`）折叠至尾 `user` 项、非 Layer 7 `synthetic: true` 工具对（`compacted_context_anchor`/`conversation_inbox_delivery`/`completion_settle_feedback`/`tool_scheduling_results` 含图）投影为结构化 `user` 项且保持持久日志不变、D5（空 `tools` 省略 `tool_choice`、`toolChoice: 'none'` 在 `completed` 与 `incomplete` 下均拒绝 `function_call`）、D8（`foldToolHistoryToPlainText` 零孤立推理项）以及空推理 delta、无 `output_index` 多项隔离、`response.completed.output` 槽位防碰撞、无索引文本 `output_item.done` 去重与交错加密推理块保序回归测试 |
| [v0-12-0-observation-watch-and-followup.test.ts](v0-12-0-observation-watch-and-followup.test.ts) | v0.12.0 四大支柱全量契约与对抗回归测试：Pillar A（`idle` 纯绑定 `followUp`/`steer`/非空 `interrupt` 原位应用零幽灵轮次、`{ safePoint: true }` 与省略 `turnId`、`idle` 既有队列 FIFO 守卫、顺序预检与非覆盖增量应用、轮次后连续前导纯绑定吸收 + 合并唯一消息轮次 + 无待决 `ask_user` 的 `wake: 'always'` 收件箱续跑、`drainPromise` 由 `whenIdle()` 同步等待及 `recover()` 兼容漂移守卫与自动排空）；Pillar B（顶层 `CallRecord.callId` 与旧 v6 `schedule.callId` 回退、`schedule.delivered = true` 仅于 `stop === 'stop' \| 'tools'` 原子落盘且 `stop: 'length'` 不误标、`ToolFactView` 零盘元数据与 `includeArguments` 安全加载［超大省略、保留假值 `prepared`、符号链接/篡改 503］、丰富有界 `WatchEvent(tool)` 严格区分内部标记与 `<= 4096 B` 内联）；Pillar C（零磁盘 I/O `artifactSource` 与 `ArtifactSlice.source` 全层级与跨语言 CAS 破平序、删盘文件 + 0 `pread` 证明及跨分支/已关闭错误码）；Pillar D（第 16 类 `WatchEvent(usage)` 覆盖 `turn`/`sideband`/`probe`/`compaction`/`recall`、失败 `recall_context` 落盘 `failedAttempt` 零泄漏、流式失败 `AttemptObservation` 用量富集、零值字段保留、`conversationId` 过滤及同批严格早于 `turn_completed` 与终态去重） |
| [v0-13-0-model-retry-and-transport-diagnostics.test.ts](v0-13-0-model-retry-and-transport-diagnostics.test.ts) | v0.13.0 五大支柱全量契约与对抗验证测试（16 项）：Pillar 1（`Profile.limits.modelRetry` 双入口校验含 `maxAttempts === 1`、规范 4 字段 `updateSurface`、零 v6 `409` 与 `updateLimits` 严拒未知键）；Pillar 2（跨主轮/`sideband`/`probe`/`compaction`/`recall_context` 有界退避重试、多尝试 `attempt:<ref>:k` 不重写 `request:<ref>`、凭证轮换、`hadDelta` 与 `retryOnMidStream`、0ms 取消/中断休眠抢占、`maxTurnModelCalls` 非掩盖推进、`turnDurationMs` 休眠超期、`context-overflow` 尝试序号提交与旁路休眠取消守卫）；Pillar 3（零依赖 `parseRetryAfterMs` 覆盖秒数饱和/重复头/严格 RFC 7231 IMF-fixdate、三内置协议无散文有界 `details`、真实子进程零 `stderr` 证明、按码白名单 `publicDiagnostics`、L2 空流可重试 `incomplete-stream` 与 `cancel > deadline > stream-idle-timeout` 严格抢占序）；Pillar 4（15 码单源 `modelRetryable` 协议对齐、第 17 类 `attempt_retry` Watch 事件、`turn_failed.details` 保留与多尝试孤儿 `pending` 恢复）；Pillar 5（`createDefaultProtocol({ proxy })` `400 invalid-proxy` 构造校验、统一 `noProxy` `*`/域名/IP/`[::1]`/`:port`/IPv4+IPv6 CIDR 与每请求 `env` 含 fail-closed `socks5://`、实时本地 HTTP 正向代理三协议 + UTF-8/单用户名 Basic 认证零泄露 + `407` 无详情 + `3xx` 禁跳转 + `204` 空体 + 重复 `Retry-After` + `WeakMap` 共享 `wireModelId` 精确路由 + `AbortSignal` 清理，以及真实 HTTPS `CONNECT` 隧道与 `https://` 代理 TLS-in-TLS、`socket.unshift(head)`、IP 字面量省略 SNI、零上游头泄露与方括号 IPv6 `CONNECT`） |
| [v0-14-0-multi-protocol-provider-overrides.test.ts](v0-14-0-multi-protocol-provider-overrides.test.ts) | v0.14.0 单逻辑 Provider 多协议模型级覆写全量契约与对抗测试（5 项）：1) 9 步校验矩阵、错误码、`null` 显式拒绝、跨层 `auth.header` 冲突与非冲突放行、`outputLimitField` 校验及 `ProviderModel` getter/TOCTOU 与后变更隔离防护；2) `resolveEffectiveProvider` 跨协议 `outputLimitField` 重置/继承、`baseUrl`/`endpoint` 跨层组合（含 `endpoint: {}` 与 `headers: {}`/`query: {}`）、剥离兄弟覆写键、`validateProvider(eff)`、幂等性与零 `undefined` 键；3) 钉死 `0.13.0` `modelBindingHash` 按位不变、继承与内联等价、`updateSurface` 模型 B 隔离与仅大小写 `changed: false`；4) 实时本地 HTTP 三协议多模型路由（`openai-responses` + `anthropic-messages` + `chat-completions`）、轮中 `steer` 跨协议切换（同逻辑 Provider 异源推理剥离与 Anthropic 无签名尾降级）、`conversation_spawn` 派生子画像与全部五类采样用途（`turn`/`sideband`/`probe`/`compaction`/`recall`）凭据与协议验证；5) 自定义 `Protocol` 装饰器运行时改写保活、直调 `defaultProtocol`/三内置适配器 `.stream(raw)` 解析与同 Provider 共享 `wireModelId` 经 `AgentServer` 无歧义 vs 直调拒斥 |
| [v0-15-0-tool-args-and-context-output-limits.test.ts](v0-15-0-tool-args-and-context-output-limits.test.ts) | v0.15.0 工具参数历史完整性、上下文百分比感知输出上限与 L2 `requestBody` 外置全量契约与对抗测试（T1–T5 + Review P1-1）：T1（IEEE-754 输出上限全表 1K/8K/32K/128K/200K/1M/fallback 与并行批次缩放、`Profile.context.{toolOutputContextRatio,maxToolOutputBytes}` 双入口校验、`updateSurface` 规范无变更与零 v6 `409`）；T2（`summarizeToolArguments` UTF-8 码点序键排序、`__proto__` 安全、`_omittedFields` 与 Tier-1/Tier-2 上限、均匀 `> 2 MiB`、`selectMessageToolArguments` 实际 Commit 1 开销扣减与 `parseToolUseInput` `NaN`/`1e999`/孤立代理项/非对象 `_value`/有界 `_raw` 防御）；T3（实时本地 HTTP Anthropic/OpenAI Responses/Chat Completions 16 KiB 与 200 KiB `write_file` 全量原文回放、350 KiB 与 1.1 MiB 摘要、10×55 KiB 并行批零 `413` 与历史 4096 字符截断日志自愈回放为 `{"_raw": ...}`）；T4（200K/32K 动态上下文输出缩放、`toModelParts` 文本预算减半与续读提示保留全额 `effectiveLimit`、`\u0000` 6× 转义二分查找、`read_artifact` 动态限幅且零二次产物、8 路并行批次共享上限、解耦 `errorContent <= 8,192` 序列化字节、`projectedContent` `[artifact:<sha256>]` 越界转续读与 `load_skill` 20K/48K/120K 动态缩放）；T5（无冗余 `call.schedule.content`、后台服务就绪 `metaIndex` 暖索引 `read_artifact`、3×35 KiB 迟到调度结果合并交付、恢复同步配对标 `schedule.delivered = true` 零重投，以及多轮 10×120 KiB `requestBody` 透明外置 + 冷重开 + `forkSession`［忽略业务 `_artifactRef`］+ `SessionInspector` + 篡改 `readRequestBody` 503 防护）；Review P1-1（两步调度 + `ask_user` 崩溃快照恢复：Pass 4b 中先前步骤已配对 `running` ACK 的在途调用保持 `schedule.delivered` 未置位，恢复续跑后经 `tool_scheduling_results` 准确交付 `interrupted-unknown` 失败回执） |
