# Changelog

本文件记录 Solaris Agent 的本地交付和正式发布。版本规则见 [根 README](README.md#版本与兼容性)，发布检查与产物记录见 [发布流程](docs/release.md)。

## 0.15.0 — 历史 `toolCalls[].arguments` 完整保真、Anthropic 非破坏回放加固与 10% 上下文自适应工具输出兜底（2026-12-03）

- **FIXED · P0 消除历史 `toolCalls[].arguments` 4,096 字符硬切与 Anthropic 回放静默退化 `{}`（`tool-conversations@0.12.0`、`model-catalog@0.7.0`）**：
  - **彻底移除 Python（`sampling.py`）与 Rust（`sampling.rs`）的 4,096 字符硬切片**，避免 `write`/`edit`/shell heredoc 等 `> 4 KiB` 工具调用落盘为非法半截 JSON 并在下一轮 Anthropic 回放时静默变空 `{}` 引发模型重复调用与 few-shot 污染；
  - **模型自生成大参数完整保真**：保持 `call:<ref>.rawArguments` 既定 `64 KiB` 外置边界不变（同时修复 Python/Rust 改为按外置 JSON 序列化字节判定 `> 65,536`，关闭 `\u0000` 6× 膨胀漏洞并保留 `v0.12.0` `parse_offload_stub` 兼容），将 `conv:<cid>:msg:<idx>.toolCalls[].arguments` 的单调用原样保真上限提升至 **`256 KiB` 内部序列化字节**（约 64K 输出 Token，避免模型刚使用 `edit`/`write` 生成内容即在历史中被截断），按实际 Commit 1 物理固定开销受 `min(384 KiB, max(0, 896 KiB - fixedCommitOverhead))` 单批保护；仅在单调用超 `256 KiB`、`> 1 MiB` 超限或极端并行大批次溢出时，按 `(serializedInnerJsonBytes ASC, origIndex ASC)` 优先保真较小调用，并对溢出项生成严格 `<= 8 KiB` 的确定性合法 JSON 摘要对象（按 Unicode 码点升序保留短顶层标量如 `file_path`/`command`/`path`［单字段 `<= 512 B`、合计 `<= 4 KiB`］、`_omittedFields`［单键 `<= 128 B`、最多 64 项、合计 `<= 2 KiB`、未列全补 `_omittedFieldCount`］与 `_argumentsTruncated`/`_argumentsOversized`/`_totalBytes`/`_artifactRef`，多调用超剩余预算时自动降级 Tier-2 极简合法 JSON 摘要；同步修复 Python 含孤立 UTF-16 代理对 `\ud800` 原始参数的 `sanitize_utf8` 统一净化）；
  - **三语言统一 `anthropic-messages` 非破坏 `tool_use.input` 解码（同时无痛兼容修复已落盘旧 v0.14.0 损坏会话）**：采用严格有限 RFC 8259 JSON 解析（拒绝 `NaN`/`Infinity`/`1e999` 防止 Python `json.dumps(allow_nan=False)` 崩溃与 JS 静默转 `null`，并清理孤立 UTF-16 代理对）：空/空白 → `{}`、合法 JSON 对象 → 原样透传、合法非对象 JSON → `{"_value": parsed}`、非法/遗留截断/非有限 JSON → `{"_raw": utf8CodepointPrefix(raw, 8192)}`（绝不静默退化为 `{}`）。[v0.15.0 归档](openspec/changes/archive/2026-12-03-v0-15-0-tool-arguments-integrity-and-context-aware-output-limits/proposal.md)
- **CHANGED · 工具输出与 `read_artifact` 从固定 `8 KiB` 升级为 10% 上下文比例自适应兜底（`tool-conversations@0.12.0`、`conversation-runtime@0.8.0`）**：
  - **`artifactRef` 截断回归防打爆上下文的安全兜底**：按当前对话生效模型 `contextTokens` 与 IEEE-754 `f64` 确定性公式计算动态上限 `resolveSingleToolOutputLimit` / `resolveToolOutputLimit`（三语言包根导出及全套 10 个常量，Rust 同步根导出 `SKILL_INLINE_RECEIPT_BYTES`）：默认取 **`10%` 上下文占比**（`floor(contextTokens * 0.10 * 4.0)`），单调用钳位至 `[max(1_024, min(8_192, ceiling, contextTokens * 4)), ceiling]`（默认硬上限 `256 KiB`；128K 模型约 `50 KiB`、200K 模型约 `78 KiB`、1M 模型封顶 `256 KiB`、8K 小模型自动收敛至 `8 KiB`），未传入 `contextTokens` 时回退至 **`64 KiB`（`65,536` B）**；同轮 `K > 1` 并行调用共享 `batchCap <= 384 KiB`（单调用 `min(singleLimit, max(1_024, floor(batchCap / K)))`）；
  - **`Profile.context` 新增可选微调字段（不进 `implementationHash` v6，零 `409`）**：支持 `toolOutputContextRatio`（默认 `0.10`，范围 `(0, 0.5]`）与 `maxToolOutputBytes`（默认 `262,144`，范围 `[4_096, 262_144]`），在 `defineProfile` 与 `createAgentServer`/`updateSurface` 双入口严格校验（拒绝越界/`NaN`/布尔/显式 `null`/Python 双别名报 `400 invalid-profile`），并在三语言 `surface/snapshot` 恒常输出规范 `context` 描述符（省略、`{}` 与显式默认值 `updateSurface.changed === false`）；
  - **全链路按 `serializedInnerJsonBytes` 贯通与 `1 MiB` 日志物理安全**：覆盖全部 4 类领域工具投影入口（`toModelParts` 持久化双份文本时自动减半文本预算、TS `continuedText` 改用 UTF-8 二分搜索、`errorContent` 独立解耦限 `<= 8,192` 序列化字节）、`read_artifact`（默认与限幅同步对齐 `effectiveLimit`、完整 JSON 页严守 `serializedInnerJsonBytes <= effectiveLimit`、移除 TS 内部 `8192` 硬限、保留 `{ value: page }` 零二次产物）、`load_skill`（内联阈值放宽为 `min(max(32 KiB, effectiveLimit), max(1_024, floor(384 KiB / batchSize)))`，TS 补齐 `entry.name` 收缩与动态最小预览预算）、Python/Rust `recall_context` 原文召回（`store_evidence` + 超 `effectiveLimit` 转 `p1.` 精确结构预览）；
  - **消除冗余调度缓存与长历史防 `413`**：三语言新提交 `call:<ref>` 停止复制冗余 `call.schedule.content`（及 Python `schedule.parts`），所有调度读路径向后兼容回退非 `running` `receiptContent`/`receiptParts`（TS 同步更新 `records.ts#isCallResultProducer`、`records/metaIndex.ts#isResultProducer` 与 `parseCallSchedule`/`boundedResult` `<= 256 KiB`）；`PairReceipts` 在途 ACK 更新与 TS `sampling.ts` `deliveredChanges` 支持 `> 768 KiB` 锁内分块，Python/Rust `materialize_late_scheduling_results` 按整行物理字节 `<= 768 KiB` 单条保底合批；三语言 `recovery` 严格仅在同步配对未配对已 ACK 调用时置 `schedule.delivered = true`（已获临时 ACK 配对的在途调用在恢复后仍经 `tool_scheduling_results` 正确送达失败回执）；TypeScript `storage/response.ts` 对 `> 64 KiB` 的 `request:<ref>` 透明外置 `{ messages, tools?, scheduling?, schedulingHistory? }` 为 `requestBody`（打通首尝无 `result` 解码、`journalCodec.ts`/`journal.ts` 热索引 `collectCodecRefs` 与 `fork.ts` 产物复制，零影响浅读与 `artifactSource`）。
- **从 `0.14.0` 升级至 `0.15.0` 须知**：
  - **100% 兼容既有 `0.9.0`–`0.14.0` v6 会话卷**：`SESSION_SCHEMA_VERSION = 6`、三语言派生 `INDEX_VERSION`（TS `4` / Python `7` / Rust `7`）、`implementationHash` v6 与 `MAX_RECORD_BYTES = 1 MiB` 均保持不变，零新增第三方依赖；此前已在 `v0.14.0` 落盘的 4,096 字符截断旧会话在升级后经 `anthropic-messages` 回放将自动以 `{"_raw": ...}` 呈现而非 `{}`；
  - 若业务或测试希望收紧单个工具输出上限，可通过 `Profile.context.{toolOutputContextRatio, maxToolOutputBytes}` 声明（不触发旧会话 `409`）；Rust 中若直接以结构体字面量构造 `ContextOptions`，请补齐 `..Default::default()` 或使用 `ContextOptions::default().with_...()` 构建器。
- **版本与验证证据**：
  - 整体与三语言包统一升至 `0.15.0`；升版 3 项共同 Schema（`tool-conversations@0.12.0`、`conversation-runtime@0.8.0`、`model-catalog@0.7.0`），其余 9 项维持原版。根规格经独立 `software-architect` 3 轮对抗审查清零全部 `4 P0 / 6 P1 / 3 P2` + `1 P0 / 2 P1 / 1 P2` 获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，三语言实现各经独立架构师深度对抗审查（Rust 首轮零缺陷、TS 清除 `recovery.ts` Pass 4b P1、Python 清除 `\ud800` 代理对 P1 与 `schedule_projection` P2）全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**（TS `429/429` + `test:package` 253 entries；Python `296 passed + 249 subtests` + `-W error` 10/10 + `check-package.py` 131 entries；Rust `333` `--all-features` / `331` default / 0 warnings / 0 `unsafe` in `llm/` + `check-package.py` `default + preserve_order` 193 entries）。

## 0.14.0 — 单逻辑 Provider 多协议模型级可选接入覆写（`model-catalog@0.6.0`）（2026-12-03）

- **ADDED · 单逻辑 Provider 多协议模型级可选接入覆写与幂等 `resolveEffectiveProvider`（`model-catalog@0.6.0`）**：
  - 在保持 Provider 顶层 `auth` 与 `baseUrl` XOR `endpoint.url` 作为默认接入配置 **100% 后向兼容**的前提下，`provider.models[]` 由 8 键扩展至 13 个严格 camelCase 键，新增 5 项可选传输覆写键：**`type?`**、**`auth?`**、**`baseUrl?`**、**`endpoint?: { url?, query?, headers? }`** 与 **`outputLimitField?`**，使多协议聚合网关/路由器（如同一逻辑 `router` 下同时提供 `openai-responses`、`anthropic-messages` 与 `chat-completions` 模型）可直接使用规范 `<providerId>/<modelId>` 完成调度与 `conversation_spawn({ model })` 选模，无需再按协议拆分为多个合成 Provider ID；
  - **严格校验与按层合并语义（三语言完全齐平）**：
    - 三语言严格拒绝任意模型键传入显式 `null`/`None`（不静默降级为“继承”），并按固定 9 步顺序返回精确 `400` 错误码（TypeScript `validateModels` 单次读取全部字段返回无 `undefined` 键的新纯对象副本，免疫 TOCTOU getter）；
    - **跨协议 `outputLimitField` 自动重置**：显式传入 `entry.outputLimitField` 时按有效 `type` 校验（不兼容报 `400 invalid-output-limit-field`）；省略且有效 `type` 与 Provider 默认 `type` 一致时继承 `provider.outputLimitField`；省略且 `entry.type` 切换至另一协议时自动重置省略（交由有效协议默认字段），严禁跨协议泄漏 `max_completion_tokens`；
    - **地址与网关子字段合并**：`entry.baseUrl` 与 `entry.endpoint.url` 同条目内互斥（同时声明报 `400 invalid-provider-url`）；声明任一地址键时替换有效地址并保留继承的 `endpoint.query`/`endpoint.headers`；允许空对象 `entry.endpoint: {}`（全量继承顶层）以及显式空 `headers: {}` / `query: {}`（清空对应继承集合）；未声明的子字段按子字段继承；
    - **跨层保留头与 `auth.header` 冲突检查**：第 7 步在单条目 `entry.endpoint.headers` 上仅校验 14 项内置保留头 + `x-api-key` + 同对象大小写重名（不再拿 `provider.auth.header` 误杀同时覆写了 `entry.auth` 的合法模型）；第 9 步统一在解析后的 `(effectiveAuth, effectiveHeaders)` 上执行跨层 `auth.header` 冲突校验（`400 invalid-provider-header`），精准捕获“继承自定义 `provider.auth.header` + 模型覆写同名头”及“覆写 `entry.auth.header` + 继承同名 `provider.endpoint.headers`”；
  - **幂等解析与自定义 `Protocol` 装饰器改写保真**：
    - TypeScript 根导出 `resolveEffectiveProvider`、`ProviderAuth`、`ProviderEndpoint`，Python 根导出 `resolve_effective_provider`，Rust 提供 `pub(crate) fn resolve_effective_provider` 与 `strip_model_transport_overrides`；
    - `resolveEffectiveProvider(provider, entry)` 始终保留逻辑 `provider.id` 不变，并从返回副本的 `models[]` 中剥离上述 5 项接入覆写键（保留全部 8 项能力/身份键），同时 `llm/attempt` 向协议层传递剥离覆写键的 `entry`——既确保 `validateProvider(eff)` 恒合法、调用 100% 幂等，又保证自定义 `Protocol` 装饰器对 `req.provider`（如动态改写 `baseUrl`/`headers`）的运行时变更在委托给 `DefaultProtocol` 时绝不被二次覆写；
  - **`modelBindingHash` 按位零漂移、`updateSurface` 头名大小写归一与全五类采样贯通**：
    - `modelBindingHash` 在 `descriptor.entry` 中剔除 5 项传输覆写键并经 `resolveEffectiveProvider` 填写顶层有效接入字段：既有单协议 Provider 的 `model_binding_hash` 与 `v0.13.0` **逐字节完全一致（既有 v6 会话零 `409`）**，继承默认与显式内联等价，修改模型 B 的覆写完全隔离已绑定模型 A 的会话；
    - 三语言 `surface/snapshot` 统一归一化顶层与模型级 `endpoint.headers` 键名及 `auth.header` 大小写，仅大小写重注册一致返回 `updateSurface.changed === false`；
    - 贯通 `turn`、`sideband`、`probe`、`compaction`、`recall` 全五类采样入口：先物化有效 Provider 再按有效 `credentialRef` 调用 `resolveCredential`；`DefaultProtocol` 在分发前先经唯一 `wireModelId` 解析条目再读取有效 `type`（同 Provider 共享 `wireModelId` 的跨协议模型经 `AgentServer` 无歧义派发，直调 `DefaultProtocol` 无条目提示时安全报 `400 invalid-model`）；同逻辑 Provider 内经 `steer` 跨协议切换（如 `openai-responses` → `anthropic-messages`）继续严格按 `<providerId>/<modelId>` 剥离异源推理元数据并自动降级尾部无签名 `thinking`。 [v0.14.0 归档](openspec/changes/archive/2026-12-03-v0-14-0-multi-protocol-provider-model-overrides/proposal.md)
- **从 `0.13.0` 升级至 `0.14.0` 须知**：
  - **100% 兼容既有 `0.9.0`–`0.13.0` v6 会话卷与既有 Provider 声明**：`SESSION_SCHEMA_VERSION = 6`、三语言派生 `INDEX_VERSION`（TS `4` / Python `7` / Rust `7`）、其余 11 项共同 Schema 与既有单协议 `model_binding_hash` 均保持不变，零新增第三方依赖，无需任何迁移代码；
  - 若业务此前因单 Provider 仅支持单一协议而被迫将多协议聚合网关拆分为 `gateway--responses` / `gateway--anthropic` 等合成 Provider ID，新会话现在可直接合并为单一逻辑 Provider ID 并在 `models[]` 中按需覆写 `type`/`baseUrl`/`endpoint`/`auth`/`outputLimitField`。
- **版本与验证证据**：
  - 整体与三语言包统一升至 `0.14.0`；仅升版 `model-catalog@0.6.0`，其余 11 项共同 Schema 维持原版。根规格与三语言实现均经独立 `software-architect` 对抗审查**一次性全部达到 `APPROVED (0 P0 / 0 P1 / 0 P2)`**（TS `423/423` + `test:package` 253 entries；Python `286 passed + 249 subtests` + `-W error` 0 warnings + `check-package.py` 131 entries；Rust `331/331` `--all-features` / `329/329` default / 0 warnings / 0 `unsafe` in `llm/` + `check-package.py` `default + preserve_order` 192 entries）。

## 0.13.0 — 可重试模型错误步内退避重试（`modelRetry` + 第 17 类 `attempt_retry`）、结构化 `details.transport`（默认零 `stderr`）与 `DefaultProtocol` 原生可选代理配置（2026-12-03）

- **ADDED · `Profile.limits.modelRetry` 与可重试模型错误步内受控退避重试（`conversation-runtime@0.7.0`、`async-execution-engine@0.5.0`）**：
  - 在 `Profile.limits` 新增可选 `modelRetry`（`{ maxAttempts?: 1..=10 [默认 4], initialDelayMs?: 0..=60_000 [默认 500], maxDelayMs?: 0..=300_000 [默认 30_000], retryOnMidStream?: boolean [默认 true] }`；显式 `maxAttempts: 1` 可关闭自动重试）：装配与热更新双入口按缺省回填后的有效值校验 `effectiveMaxDelayMs >= effectiveInitialDelayMs`（含 `maxAttempts === 1`）并规范化为统一 4 字段表面描述符（`updateSurface` 精确感知变更）；排除出 `implementation_hash` v6（对既有 v6 会话零 `409`）；三语言 `session.updateLimits` 统一以 `400 invalid-limits` 拒绝未知/非标量键（含 `modelRetry`）与同键双别名；
  - 覆盖主循环 `turn` 与 `sideband` / `probe` / `compaction` / `recall` 全五类采样入口（同步修复 TypeScript `recall_context` 此前绕过 `streamIdleTimeoutMs` 与硬编码 `:1`）：严格按封闭 4 码集合（`transport`、`rate-limit`、`incomplete-stream`、`stream-idle-timeout` 且 `retryable === true`）判定资格；同一冻结 `request:<ref>` 仅在首尝落盘一次，重试递增创建 `attempt:<ref>:1, 2, ...` 并每次重调 `resolveCredential` 支持密钥轮换；施加 `[0.5, 1.0]` 等幅抖动指数退避并尊重 `Retry-After`；
  - 严格锁定抢占优先级 **`cancel > interrupt > turnDurationMs > stream-idle-timeout`**（修复 TS `llm/attempt.ts` 空闲超时与取消/截止竞态及 L2 空流 `outcome === null` 误抛不可重试 `invalid-stream`）；退避睡眠对 `cancel`/`interrupt`/`turnDurationMs` 0ms 抢占且不写入幽灵 `attempt:(k+1)`；`maxTurnSteps` 按逻辑步计一次，`maxTurnModelCalls` 仅在退避睡眠结束且通过抢占/截止校验后递增（达上限时停止重试并呈现真实模型失败而不掩盖为 `turn-model-limit`）；同步对齐 Rust `timeout(null)` 全链路清除 `turnDurationMs`（`sampling`/`dispatch`/`settle`）；
  - 保留失败/取消尝试已观测的部分 `usage`/`finalFields`（修复 Rust `sampling.rs` 与 `sideband.rs` 丢部分用量）、修复 Rust `SidebandCancelGuard` 退避睡眠期解除武装与每尝试 `started_at`/部分用量同步、修复 Python `sampling.py` `turn-duration-exceeded` 漏结 `pending` 尝试、修复 Python `recovery.py` 漏结崩溃遗留任意编号 `pending` `attempt:*`（加载完整记录 + `sec is None` 回退）。[v0.13.0 归档](openspec/changes/archive/2026-12-03-v0-13-0-model-retry-and-transport-diagnostics/proposal.md)
- **ADDED · 零依赖 HTTP `Retry-After` 解析、无散文 `Error.details` 持久化与默认移除裸 `stderr`（`model-catalog@0.5.0`、`session-service@0.13.0`）**：
  - 三内置协议（`chat-completions`、`openai-responses`、`anthropic-messages`）在真实 HTTP `429`/`503` 读取响应体前解析首条 `Retry-After`（整数秒大数饱和钳位 + 严格 RFC 7231 IMF-fixdate 闰年/仅 GMT 校验，上限 `300_000 ms`，`503` 改判 `context-overflow` 时不附带 `retryAfterMs` 与 `details.transport`）；
  - 将封闭无散文归因直接挂入 `ModelError.details` 并经按错误码索引的白名单 `publicDiagnostics(code, details)` 净化落盘至 `attempt.error.details`、`turn.error.details`（非模型 `ServiceError.details` 原样保留）与 `WatchStream`：`transport` 封闭 7 枚举 `source` + `{ elapsedMs, bytes?, status? }`、`incomplete-stream { elapsedMs, bytes? }`、`stream-idle-timeout { limit, elapsedMs }`、`rate-limit { status?, retryAfterMs? }`（仅真实 HTTP 429 写 `status: 429`、仅有效头写 `retryAfterMs`）、`model-error` 提取 `{ upstream: { type } }` 且剥离 `upstream.message`（修复 TS 此前连带丢弃 `upstream.type`）以及三语言齐平 2xx 非 SSE `invalid-stream { status, code? }`；
  - **默认移除三语言裸 `stderr` / POSIX `fd 2` 输出**（保护全屏 TUI 与宿主结构化日志，同步清零 Rust `rust/src/llm/` 全部 `unsafe` 代码含 `write_fd` 与测试 `StderrPipe`）；修复 Python `openai_responses`/`anthropic_messages` 非 2xx 5xx 双报、统一 Rust `chat_completions` `open_stream`/`open_sse_response`（含 `/error/code` 为 `null`/数字回退 `/error/type` 与严格 `;` 前缀媒体类型）并补齐 Rust `openai_responses`/`anthropic_messages` 无效 UTF-8 帧 `stream-read-exception` 归因。
- **ADDED · 17 事件 `WatchStream`（新增 `attempt_retry`）、三语言 `delta` 与 15 码读时 `modelRetryable` 齐平（`session-service@0.13.0`）**：
  - 新增第 17 类瞬态事件 **`attempt_retry`**（`{ type: 'attempt_retry', commitSeq, conversationId, turnId?, requestRef, purpose, model, failedAttempt, nextAttempt, maxAttempts, delayMs, code, hadDelta, details? }`）：在失败尝试持久提交且未关闭会话后、退避睡眠前发射（若携带部分 `usage` 则 `usage` 严先于 `attempt_retry`），`hadDelta` 指示宿主是否需丢弃旧尝试未落盘流式草稿，非 `turn` 用途恒省略 `turnId` 且 `hadDelta === false`；
  - 三语言齐平 `delta` 事件字段 `{ type: 'delta', conversationId, turnId, requestRef, attempt, kind, blockIndex, text, sequence }`（每尝试 1-based `sequence`、自定义协议缺省 `blockIndex` 自动回退、忽略空文本分片）与 `turn_failed` 顶层透出净化 `details`（Python/Rust 同时保留 `error.details` 兼容）；
  - 三语言齐平单一 15 码 `modelRetryable(code)` 派生表（含 `stream-idle-timeout`）并在公开失败 `turns()` 读时投影 `retryable`（及 Python/Rust 顶层 `details`）而不落盘，均配备直连协议层发射器的自动化一致性测试。
- **ADDED · `DefaultProtocol` 原生可选代理配置（零新增第三方依赖，`model-catalog@0.5.0`）**：
  - 三语言默认继续保持**直连（`none` / `no_proxy`）**不劫持本地回环测试，同时原生支持三模式：**`none`**（默认直连）、**`env`**（三语言统一按每次请求解析 `http_proxy`/`HTTP_PROXY`/`https_proxy`/`HTTPS_PROXY`/`all_proxy`/`ALL_PROXY`/`no_proxy`/`NO_PROXY`——小写优先、空白视同未设、无 `://` 归一为 `http://`、无系统代理隐式回退、Python 保持 `trust_env=False` 避免 `.netrc` 注入；非法或不受支持协议如 `socks5://` 请求期 fail-closed 返回 `transport`/`send-exception` 严禁静默绕过）与显式 **`custom`**（互斥 `url` 或分协议 `http`/`https` + 统一自研 `noProxy` 匹配器支持 `*`［含 IP 字面量］、域名后缀［不误匹配 IP］、精确主机/IP［含 `[::1]`］、`:port` 与 IPv4/IPv6 CIDR）；
  - 仅接受合法 `http://` / `https://` 代理 URL（构造期严格校验报 `400 invalid-proxy`），支持 UTF-8 Basic 认证（含仅用户名 `user@`），凭据在 `Debug`/`repr` 脱敏且严禁进入错误/日志/Watch；经代理保持严禁自动跟随 3xx 重定向、HTTPS `CONNECT` 握手零上游业务头泄露、HTTP `407` 统一映射非可重试 `invalid-request`（无 `details`）；
  - **TypeScript**：保留 `defaultProtocol` 直连不变，新增 `createDefaultProtocol({ proxy })`（`ProxyConfig`/`CustomProxyConfig`/`DefaultProtocolOptions`）、`WeakMap` 精确目录项路由与零依赖 Node `http`/`https`/`tls` 转发/TLS-in-TLS `CONNECT` 传输层；
  - **Python**：保留 `DefaultProtocol()` 直连不变，导出 `ProxyConfig` 并在 `DefaultProtocol(proxy=...)`（支持 `async with`）与三适配器统一显式解析；
  - **Rust（`0.x` 显式构造变更）**：导出 `ProxyConfig`、`CustomProxyConfig` 与升级后的 `DefaultProtocol`（由 unit struct 升级为 `Clone + Send + Sync` 结构，提供 `DefaultProtocol::new()` / `Default::default()`［惰性 `OnceLock` 复用直连池］、`from_env_proxy()`、`with_proxy(ProxyConfig)`、`proxy_config()`，内部采用 `.no_proxy().proxy(reqwest::Proxy::custom(...))` 规避 `hyper-util` `NoProxy`/`Matcher::from_system` 偏差，并在 `Protocol` trait 新增带默认实现的 `stream_with_entry` 保持自定义装饰器 100% 源码兼容）。
- **从 `0.12.0` 升级至 `0.13.0` 须知**：
  - **100% 兼容既有 `0.9.0`–`0.12.0` v6 会话卷**：`SESSION_SCHEMA_VERSION = 6` 与三语言派生 `INDEX_VERSION`（TS `4` / Python `7` / Rust `7`）均保持不变，零新增第三方依赖；
  - **行为默认开启**：`Profile.limits.modelRetry` 默认启用 `maxAttempts: 4`；若宿主或单次失败测试期望关闭自动重试，显式声明 `limits.modelRetry = { maxAttempts: 1 }` 即可；
  - **Rust 构造迁移**：仅当业务直接构造 `DefaultProtocol` 字面量（如 `Arc::new(DefaultProtocol)`）时改为 `DefaultProtocol::new()` 或 `DefaultProtocol::default()`；未传 `AgentServerOptions.protocol`（即 `None`）的宿主无需任何代码改动。
- **版本与验证证据**：
  - 整体与三语言包统一升至 `0.13.0`；升版 4 项共同 Schema（`conversation-runtime@0.7.0`、`async-execution-engine@0.5.0`、`model-catalog@0.5.0`、`session-service@0.13.0`），其余 8 项维持原版。根规格（Pillars 1–4 与 Pillar 5）经独立 `software-architect` 多轮对抗审查全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，三语言实现各经独立架构师深度实测审查与跨语言边界排雷全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**（TS `418/418` + `test:package` 253 entries；Python `280 passed + 249 subtests` + `check-package.py` 131 entries；Rust `323/323` `--all-features` / `321/321` default / 0 warnings / 0 `unsafe` in `llm/` + `check-package.py` `default + preserve_order` 191 entries）。

## 0.12.0 — 观测面与 WatchHub 补全（工具入参、Async ReAct 调度、零盘读产物溯源、步级 `usage`）、binding-only `followUp` 零幽灵轮次收口与 Rust `Send` Future 加固（2026-12-03）

- **ADDED · 16 事件统一有界 `WatchStream`：步级实时 Token / Cache 用量事件 `usage` 与增强 `tool` / `tool_progress`（`session-service@0.12.0`、`tool-conversations@0.11.0`）**：
  - 新增第 16 类 `WatchStream` 事件 **`usage`**（`{ type: 'usage', commitSeq, conversationId, turnId?, requestRef, attempt, purpose, model, status, usage, finalFields? }`）：覆盖主循环 `turn` 与 `sideband` / `probe` / `compaction` / `recall` 全用途，首次进入终态（`succeeded | failed | cancelled | interrupted`，`prevStatus !== newStatus`）且经五维非负安全整数过滤后含 `>= 1` 项合法计量（接受 `0`，排除 `null`/布尔值）时零磁盘重读派生，并在同批终态 `turn_completed`/`turn_failed`/`turn_cancelled` 之前交付；同步对齐 TypeScript `probe()` 用途由 `'sideband'` 收口为 `'probe'`、Python/Rust 透传协议确认 `finalFields`、打通 Python/Rust `commit_accounting_changes`（追加成功且未关闭后发射）与 TypeScript `commitInternal` 合入 `AttemptObservation` 后的批次、并修复 TypeScript `recall_context` 失败遗留 `pending` 尝试；
  - 全面增强 **`WatchEvent(type: 'tool')`** 跨语言契约：统一包含 `requestId`、`callId?`（三语言 `call:<callRef>` 均持久顶层 `callId`，TS 兼容读取旧 v6 缺省记录回退 `schedule.callId`）、`errorCode?`、`error?`、`effectUncertain?`、`argumentsBytes?`、`argumentsOversized?`、有界内联 **`rawArguments?`**（仅当参数内联、非内部外置/超限标记且 UTF-8 `<= 4,096` 字节时附带完整 JSON 字符串；超 4 KiB、外置或超限省略，绝不发出残缺截断 JSON），以及 Async ReAct 调度状态 **`schedule?: { batchRef, ack?: 'running' | 'queued', delivered?: boolean }`**；同步补齐 TypeScript `schedule.delivered = true` 落盘（严格门控于 `stop ∈ {'stop', 'tools'}` 且覆盖 `scheduling.results` 与 `immediateReceipts` `deliveredRef`）、修复 Python `watch.py` 差量过滤丢失 `schedule.ack`/`delivered`、保留 Rust 非 ACK 系统工具终态 `schedule.batchRef` 并为 Rust `tool_progress` 补齐 512 码点 `summary`；
  - 明确持久化 `call.status` 5 态权威取值集（`'running' | 'succeeded' | 'failed' | 'not-executed' | 'backgrounded'`）。[v0.12.0 归档](openspec/changes/archive/2026-12-03-v0-12-0-observation-watch-and-followup-semantics/proposal.md)
- **ADDED · `ToolFact` 入参元数据与按需验签 `includeArguments`（`tool-conversations@0.11.0`）**：
  - `toolFacts`（`Session` / `SessionInspector`；Rust 通过非破坏性 `ToolFactsOptions` / `tool_facts_with_options` 提供）与 `toolFactsByRefs`（`Session` / `ConversationHandle` / `SessionInspector`）默认元数据零 `artifacts/` 磁盘读取即返回 `callId?`、`argumentsBytes?`、`argumentsArtifactRef?`、`argumentsOversized?`、`preparedArtifactRef?` 与 `schedule?`；
  - 新增可选 **`includeArguments?: boolean`**（默认 `false`）：开启时按需返回 `rawArguments?`（超限省略；外置 `> 64 KiB` 经非符号链接 + 整文件 SHA-256 验签还原）与 `prepared?`（仅 `null`/缺省省略，保留 `false`/`0`/`""`/`{}`，外置同样验签还原；缺失/符号链接/篡改统一报 `503 artifact-unavailable`）；三语言统一要求外置桩严格满足精确双键 + 64-hex + `bytes > 65,536`，杜绝小体积用户参数被误判为外置产物；同步修复 Python/Rust `tool_approval` 覆盖丢失 `createdAt`。
- **ADDED · 零磁盘 I/O 产物溯源 `artifactSource` 与 `ArtifactSlice.source`（`session-service@0.12.0`）**：
  - `Session` 与 `SessionInspector` 同步暴露纯内存零磁盘读接口 **`artifactSource(artifactRef, options?)`**（Python/Rust `artifact_source`），在不打开 `artifacts/` 文件、不计算整文件 SHA-256、不触发 `journal.jsonl` `pread`、不改写面向模型 `read_artifact` 工具回执的前提下 O(1) 返回分支归属产物溯源（`tool_continuation` / `tool_evidence` / `tool_arguments` / `tool_prepared` / `response_body` / `tool_image` / `message_image`；未归属返 `null`/`None`，非法格式报 `400`，未知分支报 `404`，关闭报 `503`），并在 `readArtifact` 返回的 `ArtifactSlice` 上同步附带同一 `source` 字段；
  - 统一三语言 8 级确定性 CAS 碰撞决胜序（`p1.` → `(a1) evidence` → `(a2) args` → `(a3) prepared`［各子层独立扫描取最早 `(firstCommitSeq ASC, changeIndex ASC)`］→ `(b)` 合并时间线与会计请求取最早 `(commitSeq ASC, requestRef ASCII ASC)` → `(c) continuationDigest` → `(d1) CallMeta.receiptImageRefs` 优先于 `(d2) MessageMeta.imageArtifactRefs`［最早 `(conversationId ASCII ASC, messageIndex ASC)`］，彻底消除 Rust `HashMap` 随机性与 TS 分裂扫描）。
- **FIXED · 三语言 binding-only `followUp` 零幽灵轮次收口与 Rust 公开异步句柄全量 `Send` 保证（`async-execution-engine@0.4.0`）**：
  - 修复三语言在活跃态排队不含 `message` 的 binding-only `followUp` 结束后启动空幽灵轮次的缺陷（及 TypeScript 在 `idle` 态提交 binding-only `followUp`/`steer`/非空 `interrupt` 错起轮次、以及提交期全量 `nextBinding` 快照互相覆盖的缺陷）：轮后、`resume()` 与 `recover()` 排空按 `interrupt → steer → followUp` FIFO 连续增量吸收全部队首纯绑定指令、统一跨模型清除不兼容 `effort`（Python/Rust 显式置 `null` 阻断 `defaultEffort` 回填）并钳位 `maxOutputTokens`、单次对账 `BINDING_KEY` 并清理已吸收的驱动内存队列；仅遇含 `message` 指令或可唤醒 `wake: 'always'` 收件箱（补齐 Rust 缺失的 `wake: 'always'` 排空路径并统一检查无挂起 `ask_user`）才开启唯一新轮次，否则保持 `idle`、在 `pointReady` 时补发安全点并确保 `whenIdle()` 等待排空提交完成（TS 引入同步 `drainPromise`）；
  - 修复 `paused` 态预检误叠加排队 `followUp`、Python/Rust `when_idle` 漂移忙等死循环风险（双守卫 + 零进展跳出）、`recover()` 因 `added_receipts` 漏排空及 `paused` 空 `interrupt([])` 误写 `turnId`；
  - 修复 Rust `Session::resume`（`rust/src/session/directive/control.rs`）跨 `.await` 持有 `MutexGuard` 导致的 `!Send` 与死锁隐患，并在集成测试中为 Rust 全部 **46 个公开 `async fn`** 建立编译期 `Send` 静态守卫。
- **兼容性与验证证据**：
  - **100% 兼容既有 `0.9.0`–`0.11.1` v6 会话卷**：`SESSION_SCHEMA_VERSION = 6` 与三语言派生 `INDEX_VERSION`（TS `4` / Python `7` / Rust `7`）均保持不变，零新增第三方依赖；唯一需注意的类型微调是 TypeScript `main.probe()` 的用量分组 `purpose` 与 Python/Rust 统一对齐为 `'probe'`；
  - 整体与三语言包统一升至 `0.12.0`；升版 `async-execution-engine@0.4.0`、`session-service@0.12.0`、`tool-conversations@0.11.0`，其余 9 项共同 Schema 维持原版。根规格经独立 `software-architect` 2 轮对抗审查达到 `APPROVED (0 P0 / 0 P1 / 0 P2)`，三语言实现各经 2 轮独立架构师代码审查及跨语言边界交叉验证全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**（TS `402/402` + `test:package` 247 entries；Python `258 passed + 249 subtests` + `check-package.py` 130 entries；Rust `304/304` `--all-features` / `302/302` default / 0 warnings + `check-package.py` `default + preserve_order` 189 entries）。

## 0.11.1 — `openai-responses` 无损 `reasoning_text` 回放、Layer 7 / `synthetic: true` 线层投影与三语言协议齐平补丁（2026-12-02）

- **COMPATIBLE · `openai-responses` 无损 `reasoning_text` 通道编解码与 `ContentBlock(type: 'reasoning')` 可选字段扩展（沿用 `SESSION_SCHEMA_VERSION = 6`，零新增公开配置与第三方依赖）**：
  - 针对 DeepSeek `/v1/responses` 等使用 `reasoning.content[{ type: "reasoning_text", text }]` 思考通道且严格要求同轮次 `function_call` 必须附带 `reasoning` 的兼容网关（经 9 组真实网关探针验证），在三语言 `storage/response`（及 TS `definitions/content`、`llm/attempt`）为 `reasoning` 块白名单新增两个可选非空字符串键：**`reasoningFormat?: 'content' | 'summary'`**（严格校验取值集）与 **`reasoningSummary?: string`**（仅当上游同时返回非空 `content[reasoning_text]` 与 `summary[summary_text]` 时落盘）；官方 OpenAI `summary_text` 路径与历史 v6 会话零新增字段、零磁盘膨胀；
  - 入站解码按 `output_index` 独立跟踪 `summaryText` / `contentText` / `sawSummaryDelta` / `sawContentDelta` / `reasoningId` / `encryptedContent`（覆盖 `output_item.added`、`reasoning_summary_text.{delta,done}`、`reasoning_text.{delta,done}`、`output_item.done` 与 `response.completed`/`response.incomplete` 回退，支持裸字符串与数组形态、空 `delta: ""` 不误翻格式且不抑制回退、单调 `nextOutputIndex` 消除无 `output_index` 条目及 `response.completed` 槽位覆盖冲突、交错纯加密块保序）；
  - 出站重放严格按 L4 + L2 同源 `<providerId>/<modelId>` 门控（跨模型/跨网关自动剥离全部 6 个源绑定字段 `signature`/`redactedData`/`encryptedContent`/`reasoningId`/`reasoningFormat`/`reasoningSummary`）：`reasoningFormat === 'content'` 按无损 `content: [{ type: "reasoning_text", text }]` 回放（无论是否存在 `encrypted_content`，且仅在 `reasoningId` 与 `encryptedContent` 同时存在时附带 `id`）；默认/官方 OpenAI 路径维持仅在存在 `encryptedContent` 时回放且绝不输出 `content` 字段。
- **COMPATIBLE · `openai-responses` 线层 Layer 7 与全量 `synthetic: true` 工具对投影（零持久化日志改动）**：
  - 保持持久化 `SessionJournal`、`messages()`、`messagesPage()`、`watch` 与 `announcedToolPool` ACK 不变量 100% 不变；
  - 在 `openai-responses` 出站编码中，先按尾部 `while` 循环剥离全部连续 Layer 7 通知对（`task_board_notice`、`tool_changes_notice`）并按原序合并或追加为尾部 `role: "user"` `input_text` 项（保留 Prefix KV Cache）；
  - 同步将历史中其余全部 6 类 `synthetic: true` 工具对（`conversation_inbox_delivery`、`conversation_consulted`、`completion_settle_feedback`、`completion_gate_reminder`/`completion_output_required`、`compacted_context_anchor`、`tool_scheduling_results`）在线层投影为结构化 `role: "user"` 项（`compacted_context_anchor` 透传、其余确定性包裹 `<runtime_event name="...">...</runtime_event>` 并保留多模态 `input_image` 块，纯文本模型自动降级占位），彻底消除向 Responses 网关发送未声明合成 `function_call` 或伪造 `reasoning` 引发的 HTTP 400（含模式/工具切换、动态 MCP 工具组、`postEvent`、`onBeforeSettle` 与冷启动首轮事件投递）。
- **COMPATIBLE · 三语言协议与运行时齐平修复（Carbon D1–D8 / D10）**：
  - **D1（Python）**：`storage/response.py` 白名单与 `llm/openai_responses.py` 补齐 `reasoningId` 编解码；
  - **D2（三语言）**：非 `'none'` 推理档位统一发送 `reasoning: { effort, summary: "auto" }` 与 `include: ["reasoning.encrypted_content"]`，`effort === 'none'` 仅发送 `reasoning: { effort: "none" }`（省略 `summary` 与 `include`）；
  - **D3（Rust & Python）**：Rust 为 `llm/openai_responses.rs` 与 `llm/anthropic_messages.rs` 补齐共享 L2 同源检查（并统一由 L4 `messages.rs` 复用），Python 补齐 `entry=None` 时回退 `payload["model"]` 的 L2 同源检查；
  - **D4（Rust）**：重构 `openai_responses.rs` 入站解码为按 `output_index` 追踪与完整 `response.completed` 回退提取；
  - **D5（三语言）**：`tools` 为空时省略 `tool_choice`；`toolChoice === 'none'` 在含 `response.incomplete(max_output_tokens)` 的全终态路径下严格拒绝意外 `function_call`；
  - **D6（Rust & Python）**：Rust `storage/response.rs` 全面收紧全部可选推理键拒绝空字符串 `""` 并校验 `reasoningFormat` 枚举；Rust/Python `anthropic-messages` 防护空 `redacted_thinking.data`；
  - **D7（Rust）**：`openai_responses.rs` 仅在 `!final_text.is_empty()` 时输出助手 `output_text`；
  - **D8（Rust & Python）**：`fold_tool_history_to_text`（`sideband(toolsMode='disabled')`）剥离折叠助手消息中的 `reasoning` 块，与 TypeScript 对齐；Rust 同步修复 `materialize_late_scheduling_results` 保留 `receiptParts` 图片块；
  - **D10（TypeScript）**：修正 `typescript/src/llm/README.md` 中关于 `chat-completions` 含图工具回执降级的过时表述。
- **升级与兼容说明**：
  - `0.11.1` 可直接无缝打开所有 `0.9.0`–`0.11.0` v6 会话卷（`SESSION_SCHEMA_VERSION = 6` 与全部 12 项共同 Schema 版本不变）；官方 OpenAI `summary_text` 会话在 `0.11.1` 下零新增持久键；使用 DeepSeek `reasoning_text` 通道在 `0.11.1` 新写入含 `reasoningFormat`/`reasoningSummary` 的日志记录须由 `>= 0.11.1` SDK 读取（旧版 `<= 0.11.0` 的严格键白名单不会识别这两个新增可选键）。
- **版本与验证证据**：整体与三语言包统一递增至 `0.11.1`，全部 12 项共同 Schema 维持 `0.11.0` 版本不变。三语言实现各经 2–3 轮独立 `software-architect` 对抗审查及跨语言交叉核验全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**（TS `392/392` + `test:package` 247 entries；Python `244 passed + 249 subtests` + `check-package.py` 130 entries；Rust `291/291` `--all-features` / `289/289` default / 0 warnings + `check-package.py` `default + preserve_order` 188 entries）。

## 0.11.0 — 统一内存 `SkillLoader`（彻底消除 `.skill-blobs/` 与 `skills.json`）、`Session.updateMetadata` 与只读轨迹闭环（2026-12-02）

- **BREAKING · 统一内存 `SkillLoader` 与目录变动监控，彻底移除 `.skill-blobs/`、`skills.json`、`refreshOpenSessionSkills` 与 `409 skill-in-use`（`session-configuration@0.7.0`、`conversation-runtime@0.6.0`、`tool-conversations@0.10.0`、`conversation-delegation@0.8.0`、`session-service@0.11.0`）**：
  - 新增零新增第三方依赖的统一内存技能加载与监控组件 **`SkillLoader`**（TS `createSkillLoader`、Python `SkillLoader` / `create_skill_loader`、Rust `SkillLoader::new`，位于 L3 `surface/` 并经单向 `SkillSurfaceSink` 接入 L5 `AgentServer`，维持 0 向上导入 / 0 SCC / 0 `Arc` 循环引用）：
    - 支持有序 `roots`（复用 `agentskills.io` 零符号链接安全解析器）、`staticSkills`（构造期深拷贝隔离）、同步 `transform(discovered, diagnostics)` 与 `discoverOptions`，固定按 `[...transformedDiscovered, ...staticSkills]` 与 `onDuplicate`（默认 `'first-wins'`）合并规范化并剥离宿主磁盘路径；
    - 提供只读内存枚举 `skills(filter?)`（严格校验 `SKILL_ID` 前缀语法，非法报 `400 invalid-skill-id`）、`get(id)`（非法或缺失返 `null`/`None`）、`snapshot()`、`diagnostics()`，以及合并单飞异步 `reload()`（重入 `commitMutex` 立即返 `409 reentrant-surface-update`、已关闭返 `503 loader-closed`、仅在 `sink` 成功后原子提交内存态保证零脱节/零撕裂读、释放内部锁与表面更新后再触发无锁 `onReload`）和幂等 `close()`（关闭后只读查询保留最后冻结快照）；
    - 内置零依赖防抖目录变动监控 `watch: { enabled?, pollIntervalMs? (>= 50), debounceMs? (>= 0) }`（基于有界 `lstat` 覆盖目录项、`SKILL.md` 及附属资源 `(relPath, size, mtimeNs)`，免疫根目录残留 `root/SKILL.md`、支持嵌套 `<skill>/references/SKILL.md`、Rust 在 Tokio 运行时外构造返 `400 invalid-server-config` 不 panic，Python 同步构造在首次异步服务入口自动唤醒事件循环监控），半编辑坏文件按 `'lenient'` 跳过、致命错误保留上一份有效快照并回调 `onReload({ error })`；
    - `AgentServerOptions` 接受 `skills` 或 `skillLoader`（二选一互斥，已绑定或已关闭 loader 报 `400 invalid-server-config`），在布局校验、锁获取与异步 `mcpSources` 连接全部就绪后原子执行 `loader.bind(sink)` 返回绑定时刻快照（消除启动 TOCTOU；任一启动失败自动回滚解绑）；绑定期间宿主直接调用 `server.updateSurface({ skills })` 报 **`409 skill-loader-managed`**；`server.close()` 先解绑并排空 `skillLoader` 再关会话与锁；
  - 彻底删除 `<dataDir>/.skill-blobs/`、`skills.json`、`LoadedSkillSnapshot`、`writeSkillBlob`/`readSkillBlob`、`refreshOpenSessionSkills`、`skillsRefreshed`、`skillRefreshFailures` 与 `409 skill-in-use`；单会话目录回归 **100% 自包含**（零共享目录、零每会话拷贝、零 GC；旧 v6 会话残留 `skills.json` 打开时无害忽略，`deleteSession` 尽力清理）；
  - `Profile.knowledge.defaultSkills` / `allowedSkills` 收敛为纯声明式语法选择器（删除磁盘文件永不阻断重载），显式 `skills` 严格区分 `invalid-input` / `invalid-skill-id`（工具参数为 `invalid-arguments`） / `skill-not-registered` / `skill-not-allowed`，`inheritSkills: 'intersect'` 按 `liveCatalog ∩ childAllowedSkills` 过滤，`TurnDriver` 在轮次接纳锁定不可变内存 `HostSurfaceSnapshot`，Layer 3 与 `load_skill` 三语言统一取 `pinnedSurface.skills ∩ effectiveAllowedSkillIds`；
  - 新增第 15 类 `WatchStream` 事件 **`skills_changed`**（`{ type: 'skills_changed', conversationId, generation, addedSkills, removedSkills, updatedSkills }`，基于完整规范技能描述符差异按 ASCII 排序，在任意 `changed: true` 的 `skills` 或 `profiles` 热更新时仅推送受影响未关闭对话）。[v0.11.0 归档](openspec/changes/archive/2026-12-02-v0-11-0-live-skill-loader-metadata-and-trajectory-reads/proposal.md)
- **ADDED · `Session.updateMetadata` 原子合并更新与 `rewind`/`fork`/`Session.view()` 三语言一致性（`session-service@0.11.0`、`timeline-branches@0.5.0`）**：
  - 在 `Session` 新增异步原子方法 **`updateMetadata(patch, options?)`**（Python/Rust `update_metadata`）：双 open 守卫、顶层键 Merge-Patch（显式 `null` 删键、保留嵌套 `null`、TS 拒绝 `undefined`）、空结果省略 `metadata` 返回 `undefined`/`None`、紧凑 UTF-8 `<= 16 KiB` 校验、空变更零落盘短路（`touchUpdatedAt` 默认 `false`，设为 `true` 时空 patch 亦可推进 `updatedAt`）、经标准时间线提交路径写入（不发安全点、不发 `WatchStream` 事件，允许在活跃轮次与漂移会话调用），严格不修改任何 `conversation:<cid>.metadata`；
  - 统一修复三语言缺口：Python 与 Rust `rewind(pointId)` 对齐 TypeScript 在 `next_seq` 写入显式 `forkNode`（`head !== baseHead`、`headSeq === createdSeq > baseSeq`），并在该原子批次内保留实时 `session:meta.{metadata, updatedAt, limitOverrides/maxSessionTokens}`、恢复目标 `foregroundConversationId` 并对账 `binding`；`forkSession({ metadata })` 仅覆写新会话 `session:meta.metadata` 而不再覆写 `conversation:<root>.metadata`；三语言 `Session.view()` 齐平返回 `metadata` 与派生 `updatedAt`（补齐 TS `SessionMetaRecord.updatedAt` 与尾追 `null` 清理）。
- **ADDED · `Session` 与 `SessionInspector` 完整只读轨迹闭环与派生索引升版（`session-service@0.11.0`、`timeline-branches@0.5.0`）**：
  - 在 `Session` 与 `SessionInspector` 同步暴露 **`branches()`**（按 `(createdSeq ASC, branchId ASCII ASC)` 排序、零日志正文 `pread`、三语言 8 字段逐一齐平）；
  - 为 `SessionInspector` 补齐 **`turns()`**，并在三语言 `Session` 与 `SessionInspector` 的 `turns`（省略 `conversationId` 统一取目标分支 `foregroundConversationId`）与 `toolFacts`（省略 `conversationId` 统一取目标分支全部对话）上全齐平支持可选 `branchId`（未知返 `404 branch-not-found`）；
  - 新增受控验签只读产物分片读取 **`readArtifact(artifactRef, options?)`**（Python/Rust `read_artifact`）：支持 `p1.<64-hex>` 字面匹配与 `<64-hex>` 四级确定性优先级（工具 `evidence`/`arguments`/`prepared` → 预水合 `RequestMeta.resultBodyArtifactRef`［TS `'flat'` 路由至 `responseArtifactsDir`］ → `continuationDigest` → 真实外置图片 `.bin`），严格按目标分支已提交记录校验归属（排除排队 `pending-directive` 附件、三语言统一修复 `<= 8 KiB` 内联图片 `sha256` 误索引，对无时间线节点的会计请求采用零字段 `timeline.branches` `createdSeq` 区间 + 谱系 `cutSeq` 可见性规则），强制在切片前执行非符号链接检查（Unix 额外校验 `(dev, ino)`）与整文件 SHA-256 验签（未归属返 `404 artifact-not-found`，缺失/符号链接/篡改即使 `offset >= totalBytes` 仍返 `503 artifact-unavailable`），支持 `offset`/`limit`（默认 1 MiB，上限 20 MiB）；
  - 强制递增派生索引格式版本（TS `INDEX_VERSION = 4`、Python `INDEX_VERSION = 7`、Rust `INDEX_VERSION = 7`）使既有 `v0.10.x` 暖索引自动重算，同时维持 `SESSION_SCHEMA_VERSION = 6` 不变；顺手消除 Rust `v0.10.1` 的 2 条 `dead_code` warning。
- **从 `0.10.x` 升级至 `0.11.0` 须知**：
  - **100% 兼容既有 `0.9.0`/`0.10.x` v6 会话卷**：`SESSION_SCHEMA_VERSION` 维持 `6` 不变；既有会话目录内残留的旧版 `skills.json` 打开时无害忽略、删除会话时尽力清理；不再读写 `<dataDir>/.skill-blobs/`（宿主升级后可安全删除既有 `.skill-blobs/` 目录）；既有派生 `index/` 因 `INDEX_VERSION` 递增自动重建；
  - 若业务此前使用 `updateSurface({ skills, refreshOpenSessionSkills: true })` 或捕获 `409 skill-in-use`，请移除 `refreshOpenSessionSkills` 字段；需要监控磁盘技能目录变动时改用 `createSkillLoader({ roots, watch })` + `AgentServerOptions.skillLoader`（绑定期间请经 `loader.reload()` 或 watcher 更新技能，不再直接调用 `updateSurface({ skills })`）；
  - 若业务依赖 `forkSession({ metadata })` 顺带覆写根对话 `Conversation.metadata`，请注意 `0.11.0` 起 `forkSession({ metadata })` 仅覆写 `Session.metadata`，`Conversation.metadata` 严格继承源对话出生隔离上下文。
- **版本与共同 Schema**：整体与三语言包统一升至 `0.11.0`；升版 `session-configuration@0.7.0`、`session-service@0.11.0`、`tool-conversations@0.10.0`、`timeline-branches@0.5.0`、`conversation-runtime@0.6.0`、`conversation-delegation@0.8.0`，其余 6 项共同 Schema 维持原版。根规格经独立 `software-architect` 3 轮对抗审查达到 `APPROVED (0 P0 / 0 P1 / 0 P2)`，三语言实现各经 2–3 轮独立架构师代码审查及跨语言边界交叉加固全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**（TS `386/386` + `test:package` 247 entries；Python `235 passed + 249 subtests` + `check-package.py` 130 entries；Rust `276/276` `--all-features` / `274/274` default / 0 warnings + `check-package.py` `default + preserve_order` 187 entries）。

## 0.10.1 — Rust 键序无关规范 JSON 修复（免疫 Cargo `serde_json/preserve_order` 特性统一）（2026-12-01）

- **COMPATIBLE · Rust 键序无关规范 JSON 序列化（`rust/src/util/json.rs`，零新增 crate，零共同 Schema 变更）**：
  - 修复下游 Cargo workspace 任意 crate 启用 `serde_json/preserve_order`（经特性统一使 `serde_json::Map` 从有序 `BTreeMap` 切换为插入序 `IndexMap`）时，`storage/journal_index.rs` `canonical_json` / `value_digest` 直接调用 `serde_json::to_string` 导致带 `responseRef` 的助手消息/轮次/尝试在首次浅水合（追加 `content`/`blocks`/`output`/`text` 到末尾）后与写入期摘要失配、进而触发 `503 corrupt-session` 的 P0 缺陷；
  - 在 L0 `rust/src/util/json.rs` 引入零克隆、无 `unsafe`、递归按键排序的 `canonical_json_bytes` / `canonical_json_string`，统一替换全 crate 所有确定性哈希、指纹与 CAS 附件序列化入口（`journal_index::{canonical_json, value_digest, Manifest::to_bytes, serialize_generation}`、`tool_fingerprint`、`model_binding_hash`、`canonical_directive_fingerprint`、`post_event` 幂等指纹、`implementation_hash`、`storage/response.rs` 外置 `resultBody`、`runtime/tools/{evidence,arguments}.rs` CAS 附件）；
  - 核查确认 TypeScript（`util/json.ts` `canonicalJson`）与 Python（`canonical_json` / `sort_keys=True`）均已递归按键排序，不受此问题影响；
  - 在 `rust/scripts/check-package.py` 增加 `default` + `serde_json/preserve_order` 双模式源码外消费测试（覆盖多轮 `responseRef` 活跃会话 `messages_page`、Turn 2 `BoundaryCommit`、`post_event` 乱序键幂等、暖重开与 `SessionInspector`），并实测在统一启用 `serde_json/preserve_order` 的临时 Cargo workspace 下全量通过 `solaris-agent` 全部单元测试与集成测试。
- **版本与共同 Schema**：按补丁版本规则将整体与三语言包及锁文件统一递增至 `0.10.1`，全部 12 项共同 Schema 与 `SESSION_SCHEMA_VERSION = 6` 保持不变，与 `0.9.0` / `0.10.0` 会话数据卷 100% 兼容。

## 0.10.0 — O(working_set) 惰性前缀冷开、索引化分页与摘要读路径、非阻塞异步冷开与无锁只读检视（2026-12-01）

- **O(working_set) 惰性前缀冷开与可重算 v6 派生索引（沿用 `SESSION_SCHEMA_VERSION = 6`，零破坏性卷升级，`session-service@0.10.0`）**：
  - 三语言统一将可随时丢弃重建的派生 `index/` 升级为 v6 逻辑二级元数据格式（继续沿用 `SESSION_SCHEMA_VERSION = 6`，可直接打开 `0.9.0` 会话卷并自动生成/自愈索引；零新增第三方依赖）：`manifest.json` 写入 `{ sessionId, schemaVersion: 6, initializationCommitDigest }`（彻底移除 Python/Rust 遗留 `channel`）、跨平台 Windows 兼容 `statSignals`（Rust 经 `metadata.modified()` 填充 `mtimeNs`）与 O(1) `manifest.summary`（`createdAt`、`updatedAt`、`rootProfileId`、`foregroundConversationId`、`conversationMessageCounts`、`metadata`）；`g/<gen>.idx` 保留有序 `ids` 键值序列及每提交行四类逻辑二级元数据（严格于响应水合后提取的 `messages`、`attempts`、`calls`［含同批 `changeIndex` 与产物引用］、`requests`），并保留最近 **2** 代索引文件防并发轮换读空；
  - 统一内存 `SecondaryMetaIndex` 覆盖暖加载、尾回放、冷回放、活提交与 `rewind` 墓碑（完整保留冻结分支历史版本），引入浅结果水合 `readRequestResult`（`<= 2` 行 `pread` + `<= 1` 产物读，绝不级联加载 `request.messages`）、钉死复用只读句柄（Windows `share_mode(7)`）与 `snapshotLimitOffset` 边界隔离、每行 SHA-256 校验（日志正文篡改报 `503 corrupt-session`，派生 `.idx` `valueDigest` 漂移自动回退致密回放并在可写 `close()` 原地原子自愈）以及 Overlay 零全表拷贝提交；
  - 彻底移除 Rust 历史整文件 `fs::read(&self.path)`、`ensure_logical` `panic!` 与 `#[allow(invalid_reference_casting)]` UB；将 `usage()`、`pointReady()`、`activity()`、`watch()`、`recover()`、冷 `deleteSession()`、`hasOwnPersistedArtifacts()`、`deriveAdmittedDeferredTools()`、`findLastAnnouncedToolPool()`、`postEvent()`、`projectLastResponse()` 与 `updateSurface` 排队扫描全面接入 `SecondaryMetaIndex` 与工作集，开放态 `deleteSession()` 自动跳过冗余 `publishDerived()` 刷盘。[v0.10.0 归档](openspec/changes/archive/2026-12-01-v0-10-0-lazy-session-open-and-indexed-reads/proposal.md)
- **索引化分页、批量工具事实与轻量消息摘要原语（`session-service@0.10.0`、`tool-conversations@0.9.0`、`timeline-branches@0.4.0`）**：
  - 在 `Session`、`ConversationHandle` 与 `SessionInspector` 三处同步暴露 **`messagesPage`**（支持 `latest` / `before` / `after` / `around` 四模式、按紧凑 UTF-8 JSON 字节计量 `maxBytes` 且 `around` 遇超限立即停止以保证无洞连续、单条保底推进、饱和无下溢 `hasOlder`/`hasNewer`、默认定位目标分支 `foregroundConversationId`、持久化 `tool.callId` 且不内嵌工具证据、`404 branch-not-found` / `404 conversation-not-found`，同步对齐 `listSafePoints` 未知 `branchId` 返 `404 branch-not-found`）；
  - 新增 **`toolFactsByRefs(callRefs, opts?)`**（单次上限 256 条、按首次出现稳定去重、按分支与对话句柄边界过滤、默认仅元数据零 `artifacts/` 磁盘读并补齐 `evidenceBytes`/`artifactRef`/`continuation`/`effectUncertain`、`includeValues: true` 在自有产物缺失或 SHA-256 篡改时快速返回 `503 artifact-unavailable`）；
  - 新增 **`messageSummaries`**（暖索引零 `journal.jsonl` 正文 `pread`、纯图片消息 `contentBytes = 0` 且 `preview = "[image]"`、Unicode 标量码点截断 `0..=512`、`tool.createdAt = null`、`cursor >= totalMatching` 返回空页，三处一致暴露）。
- **全链路非阻塞异步冷开/分叉、容错 `listSessionSummaries()` 与 100% 无锁只读 `inspectSession(sessionId)`（`session-service@0.10.0`）**：
  - `openSession`、`forkSession`、`inspectSession`、`listSessionSummaries` 与冷 `deleteSession` 在三语言全面消除阻塞事件循环/持锁磁盘 I/O（Rust 全面切入 `tokio::task::spawn_blocking` + Drop 安全 `PendingOpenGuard`/`ForkReaderGuard`/`Arc<AtomicBool>` 取消；Python 使用 `asyncio.to_thread` + 细粒度 `asyncio.Condition` + `cancel_event` 严格在工作线程关闭 `Journal` 与 `VolumeLock` 后释放门控；TypeScript 使用非阻塞 `fs/promises` + 同步原子发布消除微任务取消孤儿句柄竞态），保证 `openSession`/`forkSession`/`deleteSession` 取消后零锁/句柄泄漏且 `server.close()` 完整排空所有在途任务；
  - 新增不加锁、零磁盘写入、逐项容错的 **`server.listSessionSummaries()`**（支持 `'per-session-dir'` 与 `'flat'`，每项携带 `status: 'ok' | 'unsupported_schema' | 'corrupt'`；优先读取 `manifest.summary` + 精确尾部增量推进，遇 `current`/`branch:*`/`rewind:*` 或可疑篡改 `manifest` 自动回退只读 `Journal` 权威重放，自动跳过并发 `ENOENT`）；
  - 新增 100% 无锁只读检视句柄 **`server.inspectSession(sessionId)`**（单次钉死 `(fd, snapshotLimitOffset)`、容忍活写入半尾行、代际轮换自动有界重试 1 次、APFS 大小写别名返回 `404`、非 v6 返回 `409 session-schema-unsupported`、专用 11 字段 `InspectorSessionView`、同步只读方法集含 `toolValue` 与幂等 `close()` -> `503 session-closed`）。
- **从 `0.9.0` 升级至 `0.10.0` 须知**：
  - **完全兼容 `0.9.0` 数据卷**：`SESSION_SCHEMA_VERSION` 维持 `6` 不变，无需迁移既有 `0.9.0` 会话数据；首次打开或关闭旧索引时自动升级为 v6 派生索引；
  - 若宿主曾以不存在的 `branchId` 调用 `listSafePoints`，现三语言统一返回 `404 branch-not-found`（与 `messagesPage` / `messageSummaries` / `toolFactsByRefs` 对齐）。
- **版本与共同 Schema**：整体与三语言包统一升至 `0.10.0`；升版 `session-service@0.10.0`、`tool-conversations@0.9.0`、`timeline-branches@0.4.0`，其余 9 项共同 Schema 维持原版。根规格经独立 `software-architect` 2 轮对抗审查，三语言实现各经 2–3 轮独立架构师代码审查及跨语言边界交叉核对全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**（TS `378/378` + `test:package` 243 entries；Python `225 passed + 249 subtests` + `check-package.py` 129 entries；Rust `266/266` `--all-features` / `264/264` default / 0 warnings + `check-package.py` 184 entries）。

## 0.9.0 — 独立 Agent Skills 磁盘发现解析器、卷级 CAS 技能库、统一 `resolveSpawn`、保 KV Cache `load_skill`、终态自限页 `read_artifact` 与结构化实现指纹（2026-12-01）

- **独立 `agentskills.io` 磁盘发现与解析器（零新增第三方依赖，`session-configuration@0.6.0`）**：
  - 新增独立于 `AgentServer` 的纯同步解析与磁盘发现原语：`parseSkillMarkdown`、`parseSkillDir` 与 `discoverSkills(roots, options?)`（Python/Rust 按语言惯例命名，核心零新增依赖：`python/pyproject.toml` 保持 `dependencies = []`、`rust/Cargo.toml` 零新增 crate）；
  - 完整遵循 [Agent Skills Specification](https://agentskills.io/specification) 目录规范（UTF-8 BOM 剥离、CRLF 归一化、YAML 1.2 块标量 `|`/`>` 内安全保留 `---`、零缩进块序列、引号与转义感知 flow 集合、括号感知 `allowed-tools`、严格拒绝 `metadata` Tab 缩进、无符号链接跟随遍历、精确 `"SKILL.md"` 检测后停止子目录递归、`scripts/`/`references/`/`assets/` 相对资源清单枚举且绝不预读正文），支持 `idStrategy`、`idPrefix`、`onDuplicate`、`ignoreDirs` 与 `lenient`/`strict` 两档结构化 `diagnostics`；
  - 宿主在内存中自由筛选、分组或改写 `DiscoveredSkill[]` 后通过 `AgentServerOptions.skills` 或 `server.updateSurface({ skills })` 注入运行时；服务端自动剥离 `rootDir`/`skillDir`/`filePath`，公开接口、`skills.json` 与模型回执零宿主路径泄漏。[v0.9.0 归档](openspec/changes/archive/2026-12-01-v0-9-0-agent-skills-and-spawn-resolution/proposal.md)
- **BREAKING · 服务器级 `HostSurface.skills`、声明式 `Profile.knowledge` 与卷级 CAS 技能库（`session-configuration@0.6.0`、`session-service@0.9.0`）**：
  - 移除 `Profile.knowledge.{skillsDirectory, onDemandSkills, discoverableSkills}`，收敛为纯声明式选择器 `{ staticText?, defaultSkills?, allowedSkills?, disclosure?: 'auto' | 'inline' | 'search_only', catalogBudgetTokens?: number | null }`；新增 `server.listSkills(filter?)`；
  - 三语言统一 ASCII `SKILL_ID`（`1..=8` `/`-分段、UTF-8 `<= 128` 字节）与 `SKILL_PATTERN`（`*`、精确 ID、单尾通配如 `domain/*`/`domain-*`）；
  - 数据卷级无锁内容寻址不可变仓库 `<dataDir>/.skill-blobs/<sha256>.md`（`lstat` 防符号链接 + `O_EXCL` 临时文件 + `fsync` + 原子 `rename`，`deleteSession` 不删共享 Blob；`storage.sessionsDir` 首段与 `storage.lockFile` 严格拦截 `.skill-blobs` 碰撞）配轻量 `skills.json` v2 清单（零技能不写文件；损坏/非 v2/缺失/篡改统一报 `503 corrupt-session`；`conversations.create`/`conversation_spawn` 增量物化且保留既有冻结条目）；`updateSurface({ refreshOpenSessionSkills: true })` 执行全分支 `prev -> candidate` 增量校验（在用技能消失报 `409 skill-in-use`）与两阶段预写替换。
- **BREAKING · 统一子对话派生解析钩子 `resolveSpawn`、`inheritSkills` 与三入口对称化（`conversation-runtime@0.5.0`、`conversation-delegation@0.7.0`）**：
  - **彻底移除 `resolveSpawnMetadata`**（不保留兼容别名，传入即报配置错误），替换为 `AgentServerOptions.resolveSpawn(ctx) -> SpawnResolution | null | undefined`，保持两阶段短锁槽位预留并发协议（Phase-1 预占 ID 与 `maxActiveChildren` → 锁外异步调用并与调用/批次/会话取消信号竞态、`finally` 锁内原子释放 → Phase-2 按实时 `HostSurfaceSnapshot` 与实时 `skills.json` 二次核验与提交，支持 `metadata`/`skills`/`instructionPreset`/`initialTasks`，非法返回报 `400 invalid-spawn-resolution`）；
  - `Profile.delegation` 新增 `inheritSkills?: 'none' | 'intersect'`（默认 `'none'`）；`createSession` 与 `conversations.create` 对称新增可选 `skills?` 与 `instructionPreset?`；`conversation_spawn` 新增受控可选 `skills?`（受限于 `parentVisibleSkills ∩ childAllowedSkills`，仍严禁模型传入 `metadata`）；
  - 三语言统一以 `activeBinding.loadedSkills` 为 Layer 3 固定技能唯一事实源、以 `activeBinding.instructionPreset` 持久化指令预设键名（Python/Rust 不再在出生期静态拷贝 `profile.instructions`，`Directive({ type: 'instructions', preset: null })` 统一清空回归实时 `profile.instructions`）。
- **BREAKING · 保 KV Cache 的 `load_skill({ id })`、非静默两阶段披露与三语言统一终态自限页 `read_artifact`（`tool-conversations@0.8.0`）**：
  - `TurnDriver` 在轮次接纳（Turn Start）原子锁定 `(pinnedCore, pinnedSkillSnapshot)`，活跃轮次 `steer`/`interrupt` `{ type: 'skills' }` 严格取 `pinned ∩ live`；
  - 三语言统一 `load_skill` 参数为 `{ id }`，且 **永不改写 `activeBinding.loadedSkills` 或 System Prompt Layer 3**（Prefix KV Cache 0% 失效）：序列化 JSON `<= 32 KiB`（32,768 UTF-8 字节）直接作为 `role: 'tool'` 尾部回执一次完整内联返回（跳过 8 KiB `schedule.content`）；`> 32 KiB` 自动经 `addressDisplay` 持久化原始 UTF-8 正文为 `p1.<sha256>` 并返回无条件 `<= 8192` UTF-8 JSON 字节的确定性截断预览（`resources -> compatibility -> description -> name` 逐级 UTF-8 码点边界收缩）与 `nextOffset = previewUtf8Bytes`；
  - 默认目录预算升至 `2048` tokens（支持 `null` 不限）；超预算或 `disclosure: 'search_only'` 时**严禁静默截断**，输出含命名空间计数的 `<available_skills mode="search" total="N">` 摘要并从首轮恒定挂载 `search_skills({ query, prefix?, limit? })` 与 `load_skill({ id })`；
  - **三语言统一终态自封顶 `read_artifact({ artifactRef, offset?, limit? })`**：彻底移除 Python/Rust 历史 `callRef` 参数与 32,000 字符切片；默认 `offset = 0` / `limit = 8192`、超限 `limit > 8192` 自动限幅至 `8192`、`limit = 1..3` 在多字节字符起点强制推进至少 1 个完整 UTF-8 码点；经二分编码器 `encodeArtifactPage` 无条件封顶完整序列化 JSON 回执 `<= 8192` UTF-8 字节返回 `{ artifactRef, text, nextOffset, totalBytes, done }` 并终态绕过通用截断管线（绝不二次截断、绝不生成二次产物）；`p1.` 按字面 `call.continuation.p1` 匹配跨 `forkSession` 无缝续读（`forkSession` 同步复制 `continuation.digest + ".json"`），`toModelParts` 统一 `"\n"` 拼接并挂接 `p1.` 续读，完整 8 条挂载谓词覆盖 `load_skill`/`postEvent` 交接场景。
- **BREAKING · 结构化 `implementation_hash`（Descriptor v6）与 `SESSION_SCHEMA_VERSION = 6`（`session-service@0.9.0`）**：
  - Descriptor v6 仅哈希活动分支 `seedProfileIds` + `boundModels`（不含未生效排队指令模型）的结构契约不变量，彻底剔除 `workspaceInstructions`、`instructions`、`instructionPresets`、`knowledge`、`limits`、`context`、未使用 `models.allowed`/`delegation.allowedProfiles`/`settlePresets`、核心工具 `description`/`usagePrompt` 与 `humanInteraction` 软超时，日常新增技能卡或微调提示词零 `409`；
  - 在新 `profileKey` 引入、任意变更 `activeBinding.model` 的原子提交（含暂停出口与 `M1 <-> M2` 切回）及 `rewind(pointId)` 同步原子对账 `BINDING_KEY`（严格守卫冷冻分支离线结构漂移，`rewind` 与 `forkSession(pointId)` 绝不洗白离线漂移）；`compatible = (boundHash === availableHash) && referentialIntegrityOk`；
  - `SESSION_SCHEMA_VERSION` 升至 **`6`**（打开非 v6 卷零副作用返回 `409 session-schema-unsupported { found, supported: 6 }`）。
- **全仓历史死代码与旧规格清理**：
  - 系统性清理 TypeScript（净减 1,115 行）、Python（净减 1,033 行）、Rust（净减 2,537 行并补齐 `storage/response.rs:payload_original` `conv:<cid>:msg:` 齐平）中的 pre-v0.4 四通道 / IAM `authorize` / `sources` / 队列调度 v1–v4 / 冗余分支死代码，并同步清除根 `openspec/specs/` 中的历史 pre-v0.4 鉴权与四通道措辞残留。
- **从 `0.8.0` 升级至 `0.9.0` 须知**：
  - **数据卷格式不向下兼容**：`0.9.0` 仅支持 `SESSION_SCHEMA_VERSION = 6`，尝试打开 `0.8.0`（`schemaVersion = 5`）会话卷将以 `409 session-schema-unsupported` 零副作用拒绝；升级前须归档或清理历史 `0.8.0` 会话数据；
  - 将 `AgentServerOptions.resolveSpawnMetadata` 迁移为 `resolveSpawn`；将 `Profile.knowledge.{skillsDirectory, onDemandSkills, discoverableSkills}` 迁移为 `discoverSkills(...)` + `AgentServerOptions.skills` + `Profile.knowledge.{defaultSkills, allowedSkills, disclosure, catalogBudgetTokens}`；
  - Python / Rust 宿主或测试若曾直接构造 `load_skill({ skillId })` 或 `read_artifact({ callRef })` 模拟调用，请统一迁移至 `load_skill({ id })` 与 `read_artifact({ artifactRef, offset?, limit? })`。
- **版本与共同 Schema**：整体与三语言包统一升至 `0.9.0`；升版 `session-configuration@0.6.0`、`conversation-runtime@0.5.0`、`conversation-delegation@0.7.0`、`tool-conversations@0.8.0`、`session-service@0.9.0`，其余 7 项共同 Schema 维持原版。根规格经独立 `software-architect` 2 轮对抗审查，三语言实现各经 2–3 轮独立架构师代码审查全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**（TS `360/360` + `test:package` 233 entries；Python `205 passed + 249 subtests` + `check-package.py` 124 entries；Rust `255/255` `--all-features` / `253/253` default / 0 warnings + `check-package.py` 181 entries）。

## 0.8.0 — 动态 Host Surface、中性工具池、统一工具分类、三层会话覆盖栈与双模式 Sideband（2026-11-30）

- **BREAKING · 存储格式升至 `SESSION_SCHEMA_VERSION = 5` 与零副作用预检（`session-service@0.8.0`）**：
  - `ConversationRecord.birthTools` 正式替换为中性 **`ConversationRecord.toolPool`**（`{ mode: 'locked', tools }` 或 `{ mode: 'dynamic', allowedTools?, allowedGroups? }`），并新增持久化覆盖记录 `session:overrides`；
  - `openSession` / `recover` / `forkSession` 在打开可写 `Journal`、修尾或解析任何 `conversation:*` 记录之前先只读预检日志首行，发现非 v5 卷（含 v0.7.0 `schemaVersion = 4` 或未来版本）时零副作用返回 **`409 session-schema-unsupported`**（`details: { found, supported: 5 }`），绝不误报 `503 corrupt-session`。[v0.8.0 归档](openspec/changes/archive/2026-11-30-v0-8-0-dynamic-host-surface-and-tool-pool/proposal.md)
- **BREAKING · 中性 `toolPool` 取代 `birthTools` 与错误码/保留名演进（`conversation-runtime@0.4.0`、`session-configuration@0.5.0`、`conversation-delegation@0.6.0`、`tool-conversations@0.7.0`）**：
  - `Profile.toolPool` 缺省 **`{ mode: 'locked', dynamicDelivery: 'deferred', discovery: 'auto' }`**（锁止模式在对话创建时刻冻结工具白名单，不随服务热更新扩张；宿主按 Profile 显式开启 `mode: 'dynamic'` + `groups: ['mcp:*', ...]` 动态接收后台注入的工具组）；
  - `ConversationRecord.activeBinding.tools` 改为可选显式收窄清单：`Directive({ type: 'tools', tools: [...] })` 越界错误码由 `tool-outside-birth-scope` 变更为 **`403 tool-outside-pool`**，传入 `tools: null` 解除收窄恢复跟随 `toolPool`；
  - `conversation_spawn` 委派子对话严格按父 `toolPool` 边界单调求交（`'locked'` 父对话或显式 `tools` 收窄强制为 `'locked'`；`'dynamic'` 子对话物化 `allowedTools` 与 `allowedGroups`）；
  - 新增保留内置工具名 **`tool_changes_notice`**（Layer 7 合成通知标识），原协议层 `taskBoardNotice` 推广为有序 **`layer7Notices`** 管线（`anthropic-messages` 经 `while` 循环安全剥离末尾全部 Layer 7 通知后再安放 BP3 缓存断点，保护 Extended Thinking）。
- **单一原子热更新入口 `server.updateSurface(patch)` 与不可变版本化 `HostSurfaceSnapshot`（`session-configuration@0.5.0`）**：
  - `AgentServer` 暴露唯一热更新入口 `updateSurface(patch)`（Python/Rust `update_surface`），按严格锁序 `update_mutex -> 全部已打开及正在打开会话的 commitMutex(按 sessionId 升序) -> 短暂快照写锁` 串行化，并内置任务级重入守卫拦截回调重入返回 `409 reentrant-surface-update`；
  - 支持原子更新 `providers`、`profiles`、`defaultProfileId`、`registeredTools`（保留装配期已连接 `mcpSources`，禁止非 `'default'` 组）、`toolGroups`（按组键局部 upsert 或 `null` 删除，支持 `kind`/`delivery`/`enabled`）、`workspaceInstructions` 与两阶段原子 `refreshOpenSessionSkills: true`；
  - 预检覆盖全分支引用完整性（被引用 Profile 返 `409 surface-in-use`、被全分支 `activeBinding.model` 或已排队 `PendingDirective` 引用模型返 `409 model-in-use`、跨组重名返 `409 tool-name-conflict`）；解耦规范等价与闭包引用同一性（同 Schema MCP 断线重连刷新新 `execute` 闭包并返回 `retired` 排空 Promise，但不递增 `generation`、不产生噪音事件/通知）。
- **统一工具分类、三层会话覆盖栈与 6 态实时视图（`conversation-runtime@0.4.0`、`session-service@0.8.0`）**：
  - 全部工具纳入统一 `Tool` 模型，具备正交元数据 `owner: 'system' | 'registered'`、`kind: 'system' | 'builtin' | 'mcp' | 'custom'`、`group`（核心工具固定 `'default'`，MCP 服务按 `'mcp:<server>'` 分组）、`delivery: 'eager' | 'deferred'`、`fingerprint`；新增 `server.listTools(filter?)`；
  - 新增 `session.setOverrides(patch)` 支持两级作用域叠加于服务器默认状态之上：**`scope: 'memory'`（仅当前进程内存） > `scope: 'session'`（持久化 `session:overrides` 随分支/分叉/恢复继承） > `HostSurface` 默认值**，支持针对工具组或单工具开关 `enabled` 与设置 `delivery`（单工具优先于组；`'locked'` 对话允许 L2/L3 覆盖但不能突破出生锁止边界；`'dynamic'` 对话可启用服务待命 `enabled: false` 组）；
  - 新增 `session.listTools(conversationId?, { owner?, kind?, group? })` 返回 6 态精确归因（`active`、`deferred`、`narrowed_by_binding`、`disabled_by_session`、`disabled_by_server`、`outside_pool`）与来源 `overrideScope`（`'memory' | 'session' | 'none'`，内置工具按 `owner: 'system'` 标识）；`WatchStream` 新增第 14 类 **`tools_changed`** 观察事件。
- **保 KV Cache 的 Layer 7 `<tool_changes>` 差量通知与 3 点原子执行前复检（`tool-conversations@0.7.0`）**：
  - 按 `BoundaryCommit` 对比各对话 `announcedToolPool` 基准，仅在可用工具集合发生实质增减时于 Layer 7 尾部追加极简 `<tool_changes>` 差量标签（仅列工具名或工具组级增减，绝不倾倒描述/Schema，仅在 `search_tools` 已挂载时提示按需调用 `search_tools`）；4 段确定性出站 `tools` 顺序保护静态前缀零漂移；
  - 在 `BatchAdmit` 准入、审批恢复派发与宿主 `execute` 调用前 3 个检查点原子复核工具可用性与 `FrozenRequest` 冻结的 Schema 指纹：中途被禁用返回结构化 `isError: true` 回执 **`tool-disabled`**，Schema 变更返回 **`tool-changed`**；已进入运行态的 `background_task` 保持挂载直至全部后台任务排空。
- **双模式 `sideband.toolsMode: 'inherit' | 'disabled'`（`sideband-and-collaboration@0.2.0`）**：
  - `sideband`、`probe`、`SettleProbeOptions` 与压缩配置新增可选 `toolsMode`（默认 `'inherit'`，零工具执行）：`'inherit'` 原样继承目标对话有效 `tools` 与 `tool_choice: 'none'` 以复用远端 Prefix KV Cache；`'disabled'` 彻底省略 `tools`/`tool_choice`（预算不计入工具 Schema），并在出站投影阶段将历史 `tool_calls`/`tool_result` 确定性折叠为带标记纯文本（保留已有 `assistant.content`），防止 Anthropic / OpenAI 网关返回 HTTP 400；`sideband.onComplete` 移至 `commitMutex` 之外执行以消除回调内调用 `updateSurface`/`setOverrides` 死锁风险。
- **从 `0.7.0` 升级至 `0.8.0` 须知**：
  - **数据卷格式不向下兼容**：`0.8.0` 仅支持 `SESSION_SCHEMA_VERSION = 5`，尝试打开 `0.7.0`（`schemaVersion = 4`）会话卷将以 `409 session-schema-unsupported` 零副作用拒绝；升级前须归档或清理历史 `0.7.0` 会话数据；
  - 检查并迁移对 `ConversationRecord.birthTools` 的读取至 `ConversationRecord.toolPool`，以及对错误码 `tool-outside-birth-scope` 的匹配至 `tool-outside-pool`；若宿主工具使用了 `tool_changes_notice` 作为工具名请重命名；
  - 若业务希望在运行时接收 `updateSurface({ toolGroups })` 注入的动态工具（如后台异步 MCP），请为目标 Profile 显式配置 `toolPool: { mode: 'dynamic', groups: ['mcp:*'] }`（默认保持 `mode: 'locked'`）。
- **版本与共同 Schema**：整体与三语言包统一升至 `0.8.0`；升版 `conversation-runtime@0.4.0`、`session-configuration@0.5.0`、`tool-conversations@0.7.0`、`conversation-delegation@0.6.0`、`sideband-and-collaboration@0.2.0`、`session-service@0.8.0`，其余 6 项共同 Schema 维持原版。设计规格经 Claude Opus 5.5 与 Gemini 4 Carbon 独立双审 `APPROVED`，三语言全量测试（TS `351/351`、Python `208 passed + 380 subtests`、Rust `264/264`）、三语言独立代码审查（均 `APPROVED / 0 P0 / 0 P1 / 0 P2`）、源码外 `.tgz` / `.whl` / `.crate` 包消费与 `examples/macro-observatory` 示例升级（`128 passed`）全部闭环。

## 0.7.0 — 声明式存储布局、中性无品牌锁文件名、会话级排他锁与跨语言架构加固（2026-11-30）

- **BREAKING（默认值切换）· 声明式 `storage` 配置与默认中性无品牌布局（`session-service@0.7.0`）**：`AgentServerOptions` 新增可选声明式 `storage` 配置（`lockScope`、`lockFile`、`layout`、`sessionsDir`、`journalFile`）：
  - 默认锁文件名由 `.solaris-agent.lock` 切换为中性无品牌 **`.lock`**（允许自定义安全单级文件名，三语言统一按 UTF-8 字节上限 `1..=128` 校验，拒绝路径穿越、控制字符、Windows 保留设备名 `reserved-device-name` 与 SQLite sidecar 碰撞）；
  - 默认磁盘布局由 `'flat'` 切换为高度内聚的 **`'per-session-dir'`**（`<sessionsRoot>/<sid>/{journal.jsonl, artifacts/, index/, skills.json?, <lockFile>?}`，工具证据/响应正文 `.json` 与多模态 `.bin` 统一内容寻址汇聚于单一 `artifacts/`，派生索引显式绑定 `sessionId`），同时保留 `'flat'` 兼容布局与 `sessionsDir: ''` 直挂 `dataDir` 根的能力。[v0.7.0 归档](openspec/changes/archive/2026-11-30-v0-7-0-storage-layout-and-session-locks/proposal.md)
- **可选会话级排他锁 `lockScope: 'session'` 与跨进程无锁安全点分叉（`session-service@0.7.0`）**：
  - 允许无守护进程的多终端本地 CLI 应用（如 Grow v3）在多个 OS 进程间共享同一 `dataDir` 并发操作互不重叠的 `Session`，同会话双开或跨进程删除返回 `409 session-already-open`（`details: { constraint: "storage-owner", sessionId }`），对不存在会话优先返回 `404 session-not-found`（零空目录与孤儿锁残留）；
  - `forkSession(sourceId, { pointId })` 在源会话由另一进程活跃持有时走单次读快照与零副作用只读 `Journal`（不抢源写锁、不修尾、不写源索引、按存储自有 schema 槽位校验必选附件），实现跨进程并发无锁历史分叉。
- **跨语言安全与一致性加固（Claude Opus 5.5 独立审计闭环）**：
  - **POSIX 过期 inode 防脑裂与持锁原子删除**：三语言（含 TypeScript SQLite 伴随生命周期探测 fd、Python `flock`、Rust `File::try_lock()`）在 POSIX 加锁后均核对 `(dev, ino)` 并有界重试（最多 8 次）；`deleteSession` 与失败回滚均在持锁状态下先原子 `rename` 目录或锁文件至 `.delete-*`/`.delete-lock-*` 隔离区再释放锁，POSIX 下严禁释放锁后 `unlink` 原锁路径；锁文件属 SDK 内部资源，宿主进程内代码不得直接打开或关闭。
  - **未打开会话静止删除对齐**：三语言 `deleteSession` 对未打开会话统一以只读方式核验 `pointReady`，崩溃残留非静止会话统一返回 `409 session-busy`（须先 `open → recover → close` 后删除）。
  - **大小写不敏感文件系统别名防线**：在保留 `sessionId` 大小写兼容的前提下，三语言内部以日志底层文件身份（POSIX `(dev, ino)` / Windows 规范路径）反查已打开与删除中会话，拦截 macOS APFS / Windows NTFS 下对活会话的大小写别名调用（`409`），并在冷读取发现 `session:meta.sessionId` 不匹配时零副作用返回 `404 session-not-found`。
  - **启动期布局错配探测与 MCP 防泄漏**：`createAgentServer` 在 `'per-session-dir'` 下探测到遗留 `*.jsonl` 扁平文件（或 `'flat'` 下探测到 `<sid>/journal.jsonl`）时立即释放锁并以 `409 storage-layout-mismatch`（`details: { constraint: "storage-layout", expectedLayout, detectedLayout }`）拒绝启动；TypeScript 将 MCP 建连移至配置、锁与布局检查之后并在失败时完整回收。
- **从 `0.6.0` 升级至 `0.7.0` 须知**：因默认锁文件名由 `.solaris-agent.lock` 变为 `.lock`，**升级前必须先停止全部 `0.6.0` 进程**（切勿将 0.6 与 0.7 实例混跑在同一 `dataDir`）。若需原地继续使用既有扁平数据卷，请显式传入 `storage: { layout: "flat", lockFile: ".solaris-agent.lock" }`；否则请先停机归档/迁移旧 `sessions/*.jsonl` 后再以默认配置启动（未迁移时启动期将以 `409 storage-layout-mismatch` 安全拦截）。
- **版本与共同 Schema**：整体与三语言包统一升至 `0.7.0`；升版 `session-service@0.7.0`，其余 11 项共同 Schema 维持原版。三语言全量测试（TS 335/335、Python 190/190 + 380 subtests、Rust 246/246）、各语言多轮独立审查与 Claude Opus 5.5 跨语言独立审计全部闭环，源码外 `.tgz` / `.whl` / `.crate` 包消费与 `examples/macro-observatory` 示例升级全部通过。

## 0.6.0 — 通用 CompletionGate 结算裁决器、可选对话级 TaskBoard、动态子对话隔离与原生 forkSession（2026-11-30）

- **通用 `CompletionGate` 结算裁决器与运行期预设热切（`conversation-runtime@0.3.0`、`async-execution-engine@0.3.0`）**：`CompletionPolicy` 在 `'open'`、`'collaborative'`、`'strict'` 三种模式下统一支持可选 `onBeforeSettle`、命名策略表 `settlePresets` 与单轮打回上限 `maxSettleBounces`（缺省 `5`），`Directive` `BehaviorSet` 新增 `{ type: "settlePolicy", preset: string | null }` 槽支持会话中途动态激活或显式关闭门控；`TurnSettleContext` 暴露候选产出、只读 `conversationMetadata`、`taskBoard` 快照及包含未落盘文本候选且 100% 复用 Prefix KV Cache 的零污染 `probe()`；返回 `continue` 时以成对 `synthetic: true` `completion_settle_feedback` 留在本轮续跑（零伪造 `role: "user"`、绝不提前落入 `Idle` 或提前唤醒父对话 `conversation_observe(wait=true)`），返回 `pause` 时置入 `Paused(host_pause)`（携带可选 `pauseNote`，冷重开或恢复时无损重入结算而无需重复调用 `submit_turn_output`）。[v0.6.0 归档](openspec/changes/archive/2026-11-30-v0-6-0-settle-gate-and-task-board/proposal.md)
- **可选每对话结构化任务黑板 `TaskBoard` 与实时语义状态面（`tool-conversations@0.6.0`、`conversation-delegation@0.5.0`、`session-service@0.6.0`）**：`Profile.taskBoard` 支持三档渐进式配置（省略/`false` 零 Schema、零提示词、零存储开销；`true` 默认启用 `{ visibility: "tree", staleStepsReminder: 4, requireCleanOnSettle: true, maxItems: 24 }`）；支持 `initialTasks` 预置、第 1 车道 `ImmediateControl` 零槽位内置工具 `task_board`（`update | read`，保留工具名）、`conv:<cid>:board` 持久化与 `rewind` 回滚；永不写入 `system` 提示词，仅于第 7 层尾部按需投递跨压缩恢复快照与 `in_progress` 过期步数提醒（`anthropic-messages` 在安放第 3 缓存断点后再折叠进末尾 `user` 消息，100% 保护持久缓存与 Extended Thinking）；`CompletionGate` 自动拦截悬空 `in_progress` 项（每 `rev` 至多一次）；`conversation_observe` 按 `tree | ancestors | self` 拓扑权限（越权返 `403 board-access-denied`）零采样附带 `activeHeadline` 与 `taskBoard` 摘要，`WatchStream` 新增第 13 类 `task_board` 事件，`activity()`/`snapshot` 实时暴露 `activeHeadline` 与 `taskBoard` 计数，并提供 `session.taskBoard()` / `conv.taskBoard()` 只读查询。
- **动态子对话隔离钩子、四回调元数据齐平与公开 `DefaultProtocol`（`conversation-runtime@0.3.0`、`conversation-delegation@0.5.0`）**：`AgentServerOptions` 新增两阶段并发预留防竞态的 `resolveSpawnMetadata` 钩子（模型 `conversation_spawn` 仍严禁传入 `metadata`，宿主可按新建子对话动态分配独立工作树/沙盒，省略时继承父对话 `metadata`）；三语言的 `ToolContext`、`ApprovalEvaluationContext`、`TurnValidationContext` 与 `TurnSettleContext` 统一只读透传 `conversationMetadata`；Python 与 Rust 对齐 TypeScript 在包根公开导出 `DefaultProtocol` 支持薄层协议装饰器。
- **存储层原生跨会话安全点分叉 `forkSession`（`session-service@0.6.0`）**：`AgentServer` 新增 `forkSession(sourceSessionId, { pointId?, newSessionId?, metadata? })`（Python/Rust `fork_session`），从静止会话头（活跃或暂停时未指定 `pointId` 返 `409 session-busy`）或任意历史安全点（源会话活跃运行后续轮次时亦可分叉）提取可见分支路径切片并连续重排为单一未冻结分支，原子重写全新 `session:meta.sessionId` 与可选 `metadata`，仅硬链接/复制被引用的 64 位 `<sha256>` 不可变附件并保留 `p1.` 续读兼容性。
- **版本与共同 Schema**：整体与三语言包统一升至 `0.6.0`；升版 `conversation-runtime@0.3.0`、`async-execution-engine@0.3.0`、`tool-conversations@0.6.0`、`conversation-delegation@0.5.0`、`session-service@0.6.0`，其余 7 项维持原版。三语言全量测试、多轮独立 Carbon 审查（`0 P0 / 0 P1 / 0 P2`）、源码外 `.tgz` / `.whl` / `.crate` 包消费与 `examples/macro-observatory` 示例升级全部通过。

## 0.5.0 — 多协议原生适配、多模态视觉块、统一有界 WatchStream 与宿主异步事件投递（2026-11-30）

- **内置三模型线协议与跨模型推理签名隔离（`model-catalog@0.4.0`）**：`provider.type` 新增内置无状态 `"openai-responses"`（强制 `"store": false`、禁用 `previous_response_id`、限定 `max_output_tokens`）与 `"anthropic-messages"`（注入 `anthropic-version: 2023-06-01`、`effort -> thinking.budget_tokens` 映射并预留 `>= 1024` 输出余量、最多 4 个 `cache_control: { type: "ephemeral" }` 断点、五维总量语义 `Usage` 归一）；持久化 `assistant` 消息记录源 `model: "<providerId>/<modelId>"`，仅在目标模型与历史源模型一致时回放不透明推理签名（`signature`/`redactedData`/`encryptedContent`），热切模型或网关时自动剥离以防 HTTP 400。[v0.5.0 归档](openspec/changes/archive/2026-11-30-v0-5-0-multimodal-protocols-and-watch/proposal.md)
- **受检多模态 `image` 内容块与内容寻址 `.bin` 落盘（`tool-conversations@0.5.0`）**：`ProviderModel` 新增 `inputModalities?: ("text" | "image")[]`（默认 `["text"]`）；支持 `Directive` 图文消息（Rust `submit_parts`）与领域工具 `to_model_parts` / `toModelParts` 视觉回执，严格校验 `image/png`、`image/jpeg`、`image/webp`、`image/gif` 魔数与 `<= 20 MiB` 上限（拒绝外链 URL），`> 8192` 字节在锁外原子落盘 `<session>.artifacts/<sha256>.bin`；当次向纯文本模型提交图片以 `400 modality-not-supported` 拒绝，历史含图对话热切至纯文本模型时无损降级为 `[Image omitted: ...]` 文本说明。
- **12 事件有界 `WatchStream` 与全工具瞬态进度（`session-service@0.5.0`）**：统一三语言每订阅者有界队列（`128` 条或 `1 MiB`），发出 `snapshot`、`delta`、`turn_started`/`turn_completed`/`turn_failed`/`turn_cancelled`、`conversation_state`、`tool`、`tool_progress`（向全部领域工具开放 512 字符截断 `reportProgress` / `report_progress`）、`interaction`、`compaction_started`/`compaction_settled`；慢消费者溢出时清空未读缓冲并以 `503 slow-observer`（`details: { constraint: "observation", lastCommitSeq }`）结流（Rust `WatchStream::next` 变更为 `Option<Result<Value>>`）。
- **`Conversation.metadata` 与宿主 `postEvent` 异步外部事件入口（`conversation-runtime@0.2.0`、`async-execution-engine@0.2.0`、`conversation-delegation@0.4.0`）**：宿主会话与子对话创建接口支持可选只读 `metadata`（`<= 16 KiB` JSON 对象；模型 `conversation_spawn` 禁止写入 `metadata` 并自动只读继承父对话宿主 `metadata`），在 `ToolContext` 只读透传；新增 `postEvent` / `post_event` 复用持久化 `Inbox` 将监控告警、周期调度与空闲续跑事件物化为 `synthetic: true` 成对 `conversation_inbox_delivery` 记录（零伪造 `role: "user"`），校验同会话 `artifactRefs` 可达性，支持同 `coalesceKey` 未交付记录原地合并（`coalesceCount += 1`、`wake` 单调升级）与三态 `wake`（`wake: "never"` 不误唤醒 `observe(wait=true)`，且严格保护 `Paused` 与未决 `ask_user`）。
- **实时预算自省、聚焦压缩抢占与 `VolumeLock` `CLOEXEC` 加固（`async-execution-engine@0.2.0`、`context-compaction@0.2.0`）**：对齐三语言无副作用实时 `context()`/`contextBudget()` 与受 `Profile` 上限约束的单调 `Directive` `allowAskUser` 槽；`compact({ focus?, model? })` 支持聚焦提示词并抢占在途无焦点后台压缩（保证 `compaction_started`/`compaction_settled` 严格成对），压缩采样默认夹取 `maxOutputTokens <= 4096` 且锚点标注 `scope: "replaced_history_only"`；`VolumeLock` 强制设置 `CLOEXEC` 防止工具子进程继承卷锁句柄，`server.close()` 完整排空调度器、后台任务与压缩器后释放锁。
- **版本与共同 Schema**：整体与三语言包统一升至 `0.5.0`；升版 `conversation-runtime@0.2.0`、`async-execution-engine@0.2.0`、`context-compaction@0.2.0`、`session-service@0.5.0`、`tool-conversations@0.5.0`、`model-catalog@0.4.0`、`conversation-delegation@0.4.0`，其余 5 项维持原版。三语言全量测试与源码外 `.tgz` / `.whl` / `.crate` 包消费验证全部通过。

## 0.4.0 — 统一 Conversation 运行时与五层异步架构（2026-11-29）

- **Layer 1 · BREAKING**：移除历史四类独立 channel（`generation`/`workflow`/`interactive`/`loop`）与 SDK 内置 `Principal`/`submitter`/三态 `authorize` 鉴权，统一为 `Session` + `ConversationRegistry` + 声明式 `Profile`（`open | strict | collaborative` 完成策略、`persistent | ephemeral` 驻留）、`foregroundConversationId`、`reparent`、`birthTools` 冻结、拓扑结构守卫与三维解耦配额。[Layer 1 归档](openspec/changes/archive/2026-11-28-layer-1-conversation-core/proposal.md)
- **Layer 2 · BREAKING**：落地 11 相位异步 `ReActLoop`、`BoundaryCommit` 单一漏斗、唯一五车道自动重叠 `ToolScheduler`（`ImmediateControl`/`SuspendWait`/`ConcurrentPool`/`ExclusiveSerial`/`ExclusiveTerminal`）与正交 `Directive = Control × BehaviorSet` 事务引擎，按需挂载 `background_task`，并清理三个旧实验提案目录。[Layer 2 归档](openspec/changes/archive/2026-11-28-layer-2-scheduler-and-directives/proposal.md)
- **Layer 3 · BREAKING**：新增 `conversation.sideband()` 非侵入旁路采样原语（KV Prefix 一致保证）、`SidebandCommit`、`stagedBackfills` 与 `probe()`；跨对话工具拆分为五正交工具，投递内容封装为成对 `synthetic: true` 合成工具记录并严禁注入 `role: "user"`。[Layer 3 归档](openspec/changes/archive/2026-11-28-layer-3-sideband-and-collaboration/proposal.md)
- **Layer 4 · BREAKING**：引入不可分割闭合单元 `ContextUnit` 寻址、基于 `sideband` 与 `CompactionPlanSchema` 的选择性跨度压缩、后台 0.75 + 阻塞 0.95 双水位单飞协同与无锁尾部拼接，对齐分支 `rewind` 视图继承与 `recall_context` 原文精读。[Layer 4 归档](openspec/changes/archive/2026-11-28-layer-4-selective-unit-compaction/proposal.md)
- **Layer 5 · ADDED**：新增传输无关的持久化非破坏性 HITL 通道 `session.interactions`，支持同源装配的 `ask_user`（零槽位挂起）、释放并发槽位的 `tool_approval`、幂等/409 冲突结算、必填有界 `expiresAt` 默认降级与 `SIGKILL` 崩溃恢复。[Layer 5 归档](openspec/changes/archive/2026-11-28-layer-5-hitl-interaction-channel/proposal.md)
- **Windows 存储架构兼容**：补齐 Python、Rust、TypeScript 三语言在 Windows 下的目录/只读 `fsync` 跳过与 Rust 临时文件重命名前显式关闭句柄（`drop(file)`），Python 补齐 `msvcrt.locking` 与 `os.name == "nt"` 大响应替身单测（原生 Windows 实机验收暂缓）。
- **版本与共同 Schema**：整体与三语言包统一升至 `0.4.0`；新增 `conversation-runtime@0.1.0`、`async-execution-engine@0.1.0`、`sideband-and-collaboration@0.1.0`、`context-compaction@0.1.0`、`human-interaction@0.1.0`，升版 `session-service@0.4.0`、`session-configuration@0.4.0`、`tool-conversations@0.4.0`、`timeline-branches@0.3.0`、`model-catalog@0.3.0`、`usage-statistics@0.3.0`、`conversation-delegation@0.3.0`，退役旧四通道 schema。三语言均通过多轮独立 Carbon 审查 `PASS / GO` 与源码外包消费验收。

## 0.3.0 — 按需能力与核心交互（2026-11-22）

- **A · COMPATIBLE**　截断的工具结果给出首个未展示字节的偏移，模型可沿同一附件引用分页读完展示文本。[附件分页](openspec/changes/archive/2026-11-22-make-artifact-references-readable/proposal.md)
- **B · BREAKING**　`recall` 支持在已压缩历史中检索、精读和可选合成；升级前须重命名同名宿主工具，用量客户端须识别新增的 `recall` 用途。[历史召回](openspec/changes/archive/2026-11-22-recall-compacted-history/proposal.md)
- **C · BREAKING**　模型可通过 `search_tools` 发现宿主指定的延迟工具，下一次回答按真实 schema 调用；升级前须调整占用该保留名的业务工具或 MCP 前缀及其引用。[工具发现](openspec/changes/archive/2026-11-22-discover-deferred-tools/proposal.md)
- **D · BREAKING**　模型可搜索技能目录并按 ID 从会话快照加载正文；升级前须重命名占用 `search_skills` 或 `load_skill` 的业务工具。[技能发现与加载](openspec/changes/archive/2026-11-22-discover-and-load-skills/proposal.md)
- **E · COMPATIBLE**　`conversation_message` 的 `send` 模式接受可选 `artifactRef`，接收方可在同一输入树内按原生产者的当前读权续读附件。[同树附件交接](openspec/changes/archive/2026-11-22-hand-off-artifacts-within-tree/proposal.md)
- **F · COMPATIBLE**　支持 `manualCompact` 的空闲 interactive 会话可按分支头和 `operationId` 幂等提交手动压缩，后续主轮可召回被压缩的证据。[空闲手动压缩](openspec/changes/archive/2026-11-22-manual-idle-compaction/proposal.md)
- **G · BREAKING**　`interrupt` 可在原 `turnId` 内打断主回答采样并保留已取得的证据和子调查；开放入口前须升级写卷运行时，并让客户端识别 `pending` 投递态及打断说明。[同轮原位打断](openspec/changes/archive/2026-11-22-interrupt-in-turn/proposal.md)

三语言包统一升至 `0.3.0`。七项共同 schema 的新版本及其余四项的映射见[根 README](README.md#版本与兼容性)。本版还包含以下模型接入变更。

- 选中模型的完整目录 key 贯穿授权、凭证和派发。请求级绑定漂移时拒绝恢复发送。同 wire 名目录项各自使用其流上限，技能正文计入冻结请求的上下文预算。 [执行绑定与预算变更](openspec/changes/archive/2026-11-22-bind-model-execution/design.md)
- TypeScript、Python 和 Rust 的内置 Chat Completions 支持精确 POST 地址、query、普通 header 与单凭证自定义认证头。自定义网关的有效配置进入已有恢复绑定检查，凭证值仍可轮换。本版采用工作树中已有的 `model-catalog@0.2.0`。 [配置与恢复变更](openspec/changes/archive/2026-11-22-configure-chat-gateway/proposal.md)

## 0.2.1 — 本地交付

- Interactive 主对话以最终助手正文完成。未启用的 `end` 保留拒绝回执，workflow/loop 调查和显式结束 schema 的委派子对话继续使用 `end`。升级时删除 TypeScript interactive 的 `readOutput` 或 Python interactive 的 `read_output`，并让主对话提示词要求模型直接输出最终回复。已保存的历史结果仍可读取。 [Interactive 变更](openspec/changes/archive/2026-11-21-interactive-main-reply/proposal.md)
- 宿主可给 interactive `followUp` 绑定可信 `submitter`，并为指定 MCP 工具配置按实际调用签发的提交者断言。 [提交者变更](openspec/changes/archive/2026-11-19-tool-submitter/proposal.md)
- Python 在 Windows 延迟加载原生卷锁，派生索引使用二进制定位 I/O。原生 Windows 验收与权威大响应附件的目录同步仍待完成。 [Python Windows 变更](python/openspec/changes/windows-volume-storage/proposal.md)
- 三语言包统一为 `0.2.1`。`session-service`、`interactive-channel` 和 `tool-conversations` schema 升至 `0.2.0`。 [版本映射](README.md#版本与兼容性)

## 0.2.0 — workflow 同 key 在途唯一与通道期限声明（2026-11-19）

### 新增能力与行为修正

- **直接请求同 key 在途唯一**：在 workflow 的同一次 `advance` 调用内，若同一个稳定 key 的 `request()` 仍在执行，第二次同 key 调用会在配置解析、缓存查找与任何外部动作之前以 `invalid-workflow-call` 拒绝。在途直接请求集合独立于子调查集合，不阻塞 `save` 或 `finish`，避免并发重复调用同一稳定 key 造成双次模型采样与缓存静默覆盖（[2026-11-18-unique-direct-request-key](openspec/changes/archive/2026-11-18-unique-direct-request-key/proposal.md)）。
- **workflow 通道期限声明**：`WorkflowChannel` 支持声明可选的 `timeoutMs`（Rust 为 `timeout_ms`），校验规则与 generation、interactive、loop 一致。声明后，普通输入接纳与分支显式续行各自按接纳时刻计算并写入 `deadlineAt`；同一输入执行 `recover` 时沿用原期限而不刷新。会话配置面以通道声明值为上限开放 `limits.timeoutMs`（仅允许收紧，不允许放宽）；`timeoutMs` 与 loop 通道一致，不纳入 `implementationHash`（[2026-11-19-workflow-deadline-declaration](openspec/changes/archive/2026-11-19-workflow-deadline-declaration/proposal.md)）。
- **声明与检查点说明对齐**：统一三语言 `advance` 检查点说明（`state` 仅在 `initial` 写入，后续 `save` 追加到 `saved["n"]`），修正 Rust `ValidateOutput` 签名文档的参数顺序说明。

### 版本与共同 Schema

- 整体版本与 TypeScript、Python、Rust 包版本统一升至 `0.2.0`。
- `workflow-channel` 与 `session-configuration` 共同 schema 升至 `0.2.0`；其余 9 项共同 schema 维持 `0.1.0`。

### 兼容性与升级说明

- 未使用上述新增能力时，三语言行为与 `0.1.0` 保持一致。未声明 `timeoutMs` 的 workflow 输入记录不含 `deadlineAt`（缺失表示无期限），`0.1.0` 数据卷可直接冷打开。
- Rust 下游若以结构体字面量直接构造 `WorkflowChannel`，需补充 `timeout_ms: None`（或具体期限值）；通过 `define_workflow_channel` 构造函数声明的代码无需修改。

### 验证记录

- 三语言全量测试通过：TypeScript 2678 项、Python 1694 项（1822 subtests）、Rust 默认与全特性测试全部通过。
- 源码目录外 npm tarball、Python wheel（默认与 `[mcp]`）、Rust `.crate` 独立消费验证通过。

## 0.1.0 — 首个正式发布基线（2026-11-17）

### 交付范围

- TypeScript、Python、Rust 三套原生云端 Agent SDK，共同实现根 OpenSpec 定义的公开接口与执行语义。
- 四类通用 channel：单次 `generation`、`interactive` 多轮对话、`workflow` 检查点调查、`loop` 固定间隔调度。
- 持久接纳、按 `requestId` 幂等返回、三态授权、停止优先、显式 `recover`、请求冻结与进程级数据卷独占锁。
- 本机与可选 MCP 工具注册、原始结果与有界模型投影分离、不可变附件分片读取、普通工具批次有界并发（`maxConcurrentTools`）。
- workflow 必备 `end` 工具、漏调 `end` 的原预算内纠正、已提交工具事实分页读取。
- 受监督的子调查委派：并行创建、`observe(wait=true)` 无采样等待、`ask` 闭合快照问答、`send` 线索投递、局部取消与代数上限控制。
- `interactive` 与 `workflow` 同文件分支时间线、安全截点、`rewind` 分支重选、固定分支历史与显式 `continueWorkflow`。
- 已闭合历史范围的阻塞摘要压缩、`steer` 同轮补充、`interruptAndSend` 原子打断发送。
- 会话配置选项、skills 目录选择、输入树共享执行预算、实现绑定检查与 `interactive` 空闲显式 `rebind`。
- 会话元数据、会话列表、静止删除，以及消息、用量、活动、工具事实、工具值、上下文预算、完整模型响应的固定范围只读查询与 `watch` 异步观察流。

### 版本与共同 Schema

- 整体版本与 TypeScript、Python、Rust 包版本均为 `0.1.0`。
- 11 项共同 schema（`session-service`、`session-configuration`、`generation-channel`、`workflow-channel`、`interactive-channel`、`loop-channel`、`tool-conversations`、`timeline-branches`、`model-catalog`、`usage-statistics`、`conversation-delegation`）均为 `0.1.0`。
- 各语言内部 JSONL 格式与内存投影不属于跨语言公共契约，不承诺跨语言互开同一数据卷。

### 边界与已知限制

- SDK 仅交付进程内编程接口；对外 HTTP/SSE 路由、身份认证、部署编排与业务前端由宿主应用实现。
- 主动或提前后台压缩、权限模型分类、按需 `load_skill` 工具、额外内置模型协议、通用 hook、跨会话报告与反馈改进闭环（Feedback）尚未纳入核心包交付范围。
- 许可证为 Proprietary / All rights reserved，仅用于私有 registry 或书面授权交付。
