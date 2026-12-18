# 发布流程与版本记录

本文档记录 Solaris Agent 的正式发布流程、版本递增规则、发布前检查清单以及各版本的构建产物记录。版本与兼容性政策的规范定义见 [根 README](../README.zh-CN.md#版本与兼容性) 与 [多语言 SDK 规格](../openspec/specs/multilanguage-sdk/spec.md)。

## 当前发布概览

- **当前已发布稳定版本（`2.0.1`，根规格基线 `2.0.0`，tag `v2.0.1`、`go/v2.0.1`、`go/mcp/v2.0.1`）**　在 `2.0.0` 根规格基线与全部 12 项共同 Schema / `SESSION_SCHEMA_VERSION = 8` 零变更前提下的四语言对齐补丁修复版本：修复 Rust / Python / Go 三端 `VolumeLock` 在 `close()` / `Release()` 与 stale-inode 回滚时仅 `close(fd)` 未先显式调用 `flock(LOCK_UN)` / `UnlockFileEx` 导致同进程并发 `fork()..execve()` 期间短暂保留内核锁并偶发虚假 `409 volume-already-open` / `409 session-already-open` 的真实生产锁竞态（补充三端 `dup` `f_count = 2` 确定性回归单测）；同步加固 Go `TestV150_ReviewP1_2` 确定性流关闭同步通道与 TS / Python / Rust `v0.19.0` QNX 迟到回复隔离测试超时边界，经 npm / PyPI / crates.io / Go Module Proxy 与 GitHub Release 正式对外发布。[变更与升级说明](../CHANGELOG.md)
- **历史基线（`2.0.0`，根规格基线 `2.0.0`，tag `v2.0.0`、`go/v2.0.0`、`go/mcp/v2.0.0`）**　Solaris Agent 首个 `2.x` 主版本干净架构重构，升版 9 项共同 Schema 至 **`2.0.0`**（`context-compaction`、`tool-conversations`、`session-configuration`、`timeline-branches`、`async-execution-engine`、`session-service`、`usage-statistics`、`conversation-runtime`、`model-catalog`，其余 3 项维持 `1.0.0`）：升级 **`SESSION_SCHEMA_VERSION = 8`**（冷开 `< 8` 旧卷报 `409 session-schema-unsupported { found, supported: 8 }`；侧车派生索引 TS `8` / Python, Rust, Go `10`）、**`implementationHash` v8**（正名 `delegation.maxOpenChildren`）、四语言统一 Schema v8 `CompactionViewRecord`（含严格升序叶级 `unitRanges` 与多代 `summaryRanges`，叶界 `startUnitId`/`endUnitId`）及 Go Semantic Import Versioning `/v2` 模块路径（`github.com/LordCasser/solaris-agent/go/v2` 与 `.../go/mcp/v2`）；彻底移除 `recall_context` 内部 LLM 合成（删除 `question`、`Profile.context.recall.synthesis`/`recall_synthesis`/`RecallSynthesis`、`ModelErrorPurpose` `"recall"` 与 `call.recallRequestRef`），将 `Profile.context.recall` 收口为 `{ maxPageBytes?, spineMaxBytes? }` 并导出 5 个 Recall 常量；落地投影期全 XML 转义 `<compacted_context>` + 30% 净节省封顶 `<unit_spine>`（同源 `afterTokens` 核算）、Layer 4a `<recall_context>` 同源指引及 100% 纯本地零 LLM 终态三模式 `recall_context`（零标准库 Unicode 依赖纯码点分词、64 位纯整数 4 域 BM25F、5 段 128 位 MAC + 64 位水位消息指纹 `rc1.<mac22>.<wmTag11>.<watermark_b36>.<rank_b36>` 游标、Range `in_active_context` 桩与 4 级超宽单步保底阀、统一原始 UTF-8 字节坐标系透明水合 `p1.` 与外置 `callId` `rawArguments`）；经独立 `software-architect` 三轮零预设跨语言对抗审查清零全部首轮 `4 P0 / 5 P1 / 4 P2` 与次轮 `3 P1 / 3 P2` 获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，经 npm / PyPI / crates.io / Go Module Proxy 与 GitHub Release 正式对外发布。[变更与升级说明](../CHANGELOG.md)
- **历史基线（`1.5.0`，根规格基线 `1.5.0`，tag `v1.5.0`、`go/v1.5.0`、`go/mcp/v1.5.0`）**　在 `1.x` 主版本下完全后向兼容升级 **`async-execution-engine@1.2.0`** 与 **`session-service@1.4.0`**（其余 10 项共同 Schema 不变，`SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7 零迁移兼容）：四语言同步落地显式取消/终止活跃流式采样时的受限展示级部分输出持久化回放 **`TurnRecord.partialOutput`**（严格隔离 `conv:<cid>:msg:*`、三协议 `llm/projection`、`CompactionView`、`delegation_settled` 与轻量 `WatchEvent(turn_cancelled)`；L1 纯内存零 I/O 独立双配额 `64 KiB` text / `32 KiB` reasoning / `64` 块按 `serializedInnerJsonBytes` 严格前缀单调防 `413`、彻底剥离 `signature` 与未闭合工具调用片段；精确锚定未配对回执与 `stagedEvents` 物化后的 `afterMessageIndex`［`null` 恒序列化］；`Session.Close()`/`Server.Close()` 零落盘；四语言统一 `> 512 KiB` 分块取消 `stagedEvents` 单调前缀裁剪与 `turn:cancelled` + 委派严格先于 `conversation:idle` 落盘的崩溃恢复不变量；完整排除重试作废/退避/`interrupt`/纯工具流/零增量/旁路与 `recover()`，并在暖/冷/`SessionInspector`/`forkSession`/`rewind` 全分支一致）；经多轮独立 `software-architect` 零预设跨语言对抗审查清零全部机制与结构缺陷获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，经 npm / PyPI / crates.io / Go Module Proxy 与 GitHub Release 正式对外发布。[变更与升级说明](../CHANGELOG.md)
- **历史基线（`1.4.0`，根规格基线 `1.4.0`，tag `v1.4.0`、`go/v1.4.0`、`go/mcp/v1.4.0`）**　在 `1.x` 主版本下兼容升级 **`model-catalog@1.2.0`**、**`async-execution-engine@1.1.0`** 与 **`session-service@1.3.0`**（其余 9 项共同 Schema 不变，`SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7 零迁移兼容；含 `provider_protocol_error` 准确度修正与 TypeScript `AttemptRetryWatchEvent.code: string` 窄幅放宽说明）：四语言同步落地内置三协议 SSE 结构化 `provider_protocol_error` 默认识别为可重试 `transport`（`sse-error-token`）、正交无屏障 `ModelError.raw`（`UpstreamRawError`，保留 `httpStatus`/`contentType`/`retryAfter`/`requestId`/未脱敏 `body <= 64 KiB`/完整 `json`/线性凭据脱敏 `cause <= 4096 B`，HTTP `407` 维持零读体）、贴近四语言原生特性的纯运行态 `AgentServerOptions.modelErrorPolicy`（锁外覆盖 `turn`/`sideband`/`probe`/`compaction`/`recall` 五类用途，支持 `default`/`retry`/`compact_and_retry`/`fail`，严格守护硬上限与 fail-closed `400 invalid-model-error-policy` 隔离），并同步修复四语言 `openai-responses` 函数工具显式 `"strict": false`（避免省略触发严格模式死锁，保留 `json_schema` `strict: true`）及 `search_tools` 结构化 `400 invalid-arguments` `details` 有界回执对齐；经独立 `software-architect` 两轮对抗审查清零全部 `1 P0 / 4 P1 / 5 P2` 获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，经 npm / PyPI / crates.io / Go Module Proxy 与 GitHub Release 正式对外发布。[变更与升级说明](../CHANGELOG.md)
- **历史基线（`1.3.0`，根规格基线 `1.3.0`，tag `v1.3.0`、`go/v1.3.0`、`go/mcp/v1.3.0`）**　按 `1.x` 行为收敛例外升级 **`tool-conversations@1.3.0`**（其余 11 项共同 Schema 不变，`SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7 零迁移兼容）：四语言同步落地 6,144 字节有界 `<deferred_tools>` 渐进目录（单条描述折叠换行并截断至 256 UTF-8 字节、超限贪心 `... and M more` 分组计数、`toolsMode: "disabled"` 旁路与 `recall` 合成省略）、平铺 LLM Provider 兼容 `search_tools` 参数 Schema、发现与准入分离（`{ query, group?, limit? }` 仅精确完整名/唯一短名自动准入、`{ names }` 原子批量准入、四语言实时重算有效延迟池）、共享纯排序（含 `search_skills` 与 `*` 规范序）及 Journal 显式 `admitted` 准入推导（兼容 `1.0.0`–`1.2.0` 既有数据卷），经独立 `software-architect` 跨语言对抗审查与复审清零全部 `2 P1 / 2 P2` 获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，经 npm / PyPI / crates.io / Go Module Proxy 与 GitHub Release 正式对外发布。[变更与升级说明](../CHANGELOG.md)
- **历史基线（`1.2.0`，根规格基线 `1.2.0`，tag `v1.2.0`、`go/v1.2.0`、`go/mcp/v1.2.0`）**　在 `1.x` 主版本下完全后向兼容升级 **`session-service@1.2.0`**（其余 11 项共同 Schema 不变，`SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7 零漂移）：四语言同步落地 `WatchStream` 订阅期事件类型过滤（`includeTypes`/`excludeTypes`，19 规范类型与统一 `snapshot` 过滤）、可选无损按对话流因果屏障 `delta` 合并（`coalesceDeltas`）、两级有界队列配置（`AgentServerOptions.watch` + `WatchOptions`，默认 `128` 条/`1 MiB`，硬边界 `[1, 16_384]` 条与 `[1 KiB, 64 MiB]`）、`ConversationHandle.watch` 齐平、TypeScript L5.0 `WatchHub` 抽离、Go 动态增长环与 `lastCommitSeq` 交付对齐及无锁 19 位 `activeTypeMask` 快路径，经独立 `software-architect` 复审达 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，经 npm / PyPI / crates.io / Go Module Proxy 与 GitHub Release 正式对外发布。[变更与升级说明](../CHANGELOG.md)
- **历史基线（`1.1.1`，根规格基线 `1.1.0`，tag `v1.1.1`、`go/v1.1.1`、`go/mcp/v1.1.1`）**　四语言首个 **Apache License 2.0** 公共生态正式对外发布版本（零 API/Schema 破坏，`SESSION_SCHEMA_VERSION = 7`）：全仓 6 份 `LICENSE`、清单与发布校验切换为官方逐字 `Apache-2.0`，完成四语言全自动化公开发布流水线接入——npm（[publish-npm.yml](../.github/workflows/publish-npm.yml) OIDC + Provenance）、PyPI（[publish-pypi.yml](../.github/workflows/publish-pypi.yml) OIDC + PEP 740）、crates.io（[publish-crates.yml](../.github/workflows/publish-crates.yml)）与 Go Module Proxy（`proxy.golang.org` 公开直连 `go/v1.1.1` & `go/mcp/v1.1.1`），并同步刷新全部中英文 README 安装指引与 GitHub Release 说明。[变更与升级说明](../CHANGELOG.md)
- **历史基线（`1.1.0`，tag `v1.1.0`、`go/v1.1.0`、`go/mcp/v1.1.0`）**　在沿用 `SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7 零迁移前提下，兼容升级 **`session-service@1.1.0`** 与 **`model-catalog@1.1.0`**（其余 10 项共同 Schema 维持 `1.0.0`）：四语言统一落地有界上游错误诊断持久化透传（HTTP 非 2xx［除 407，上限 `64 KiB`，截断/畸形 JSON 禁退化纯文本］、2xx 非 SSE 与 SSE 错误帧统一提取 `status?` 与 `upstream.{type?, code?, message?}`，按 UTF-8 码点边界截断至 `<= 4096` 字节、不做 SDK 侧脱敏改写，经 `publicDiagnostics` 一致持久化进 `attempt`/`turn`、`WatchStream`、`turns()` 与 `SessionInspector.turns()`）及 `GENERIC_OVERFLOW_ERROR_TYPES` 补全 `"invalid_request"`（大小写无关 + 整值 `400`/`413` 数值 `code`）；同期纳入原生 Go 1.24.0 SDK（零 `unsafe`、独立可选 `go/mcp` 子模块、3 轮架构师 `APPROVED` + `d5e01f2d` 8 项与四分区 83 项深度审计清零），并全量清零 `v1.0.0` 审查 12 项与 `v1.1.0` 发布前独立审查 14 项 + 3 项跨语言补齐缺陷（持久化 `call.replay`、叶子单批/大非叶分片 `reparent`、活跃 `subtree-reparent:*` 阻断 `create`/`spawn`、Python+Rust 崩溃保留已确认 `ask_user` 回答及移除技能幂等重放、Go 提交后写 `LimitOverrides`/绑定方法替换检测/`maxDepthCeiling` 恢复/取消安全 `Close`、TS 跨更新工具身份保真与 Rust 取消安全 `close()`/删除错误传播）。根规格基线与四语言统一对齐至 **`1.1.0`**；后续根 spec 未变时的单语言 bug 修复仅独立递增本语言 `PATCH`（通过 `<lang>/vX.Y.Z` 标签发布）。[变更与升级说明](../CHANGELOG.md)
- **历史基线（`1.0.0` GA，tag `v1.0.0`）**　Solaris Agent 首个正式稳定主版本：100% 承继 `0.20.0` Pre-1.0 冻结公开 API、严格 6 层无环 DAG 源码架构与 `SESSION_SCHEMA_VERSION = 7` / `implementationHash` v7（与 `0.19.0` / `0.20.0` 数据卷零漂移兼容，零新增第三方依赖、`python/pyproject.toml` 核心 `dependencies = []`、Rust `llm/` 零 `unsafe`）；按 [multilanguage-sdk](../openspec/specs/multilanguage-sdk/spec.md) 正式版本规范将整体版本、三语言包版本、三语言锁文件与全部 12 项跨语言共同 Schema 同步晋升至 **`1.0.0`** 纳入稳定主版本兼容性承诺；重写默认英文 `README.md` 与中文 `README.zh-CN.md`（根仓库及三语言分包均提供双语 README，不含 changelog 堆砌，附 `docs/diagrams/` 三张架构矢量图），修复 Python 3.12 下 `journal_index.py` 类型注解导入问题，并新增 [.github/workflows/release.yml](../.github/workflows/release.yml) 保持私有仓库前提下自动发布私有 GitHub Release（附带三语言产物与 `SHA256SUMS.txt`）及私有 GitHub Packages npm 包（`@lordcasser/solaris-agent@1.0.0`）。[变更与升级说明](../CHANGELOG.md)
- **历史基线（`0.20.0`）**　Pre-1.0 公开 API 冻结、跨语言边界收口、结构重构与全量文档刷新专版（tag `v0.20.0`，沿用 `SESSION_SCHEMA_VERSION = 7` 与按位稳定 `implementationHash` v7，TS 侧车索引递进至 v7 `journal-dense-v7` 自动重建，Python/Rust 维持 v9）：五项 Pre-1.0 API 冻结（`terminate()`/`conversation_terminate`、`postToInbox()`、`resume(id?)` + 单锁原子 `resumeAll()`、`maxOpenChildren`/`409 max-open-children`、统一 5 动词 `ConversationHandle` + Rust `Unspecified`）、跨语言边界收口与 3 项黄金消费端冻结验收、O(本轮委派) 索引 + L2/L4 校准策略解耦 + L2 `llm/estimate` + 超大单体文件拆解，以及全面刷新 `docs/manual/` 10 篇与 `docs/design/` 23 篇文档（升版 8 项共同 Schema）。
- **历史基线（`0.19.0`）**　完成 Schema v7 架构收口四大支柱与发布前精修三语言齐平交付：（1）升级 `SESSION_SCHEMA_VERSION = 7`、`implementationHash` v7 与派生索引（TS v6 / Py & Rust v9），以 12 类封闭规范原生 `role: "event"` 全面取代 `synthetic: true` 合成工具对，落地 `SidebandCommit.recordEvent`、`stagedEvents` 全退出物化、原子 `ContextUnit` `"event"` 单元与精简三协议 `llm/projection`；（2）分离监督树与委派等待，落地 `delegation:<callRef>` 与第 8 内置工具 `conversation_delegate`（`1 delegation = 1 dedicated Turn`）、`conversation_spawn(prompt?)` 单批原子落盘、`CompletionGate` Step ②（`delegation_settled` / QNX 隔离 / POSIX `WUNTRACED` / 传递 `SIGTTIN` HITL 冻表 / OTP `DOWN`）与 `activeDelegation` 精确无环等待图；（3）三语言齐平 `usage-statistics@0.4.0`（含 7 字段 `cache`、`503 usage-overflow` 与真 Unicode 标量码点排序）、`maxSessionTokens` 确认下界 + `429` 预检及统一 `effectUncertain`/错误码矩阵；（4）O(1) 缓存冻结只读 `server.modelDefaults()`（`fallbackEffort` 零旧名别名）与开放式 `bindingFallback`（默认 `'fallback'` / `'strict'` / 自定义同步回调，严格区分在线与真冷开相位）、`<= 512 KiB` 可恢复分批关闭与持久化 `subtree-close:<targetId>` 意图屏障、零正文紧凑取消墓碑、OpenAI `strict: true` 压缩规划与最长前缀拟合 `[u_1..u_k]`、严格 O(1) 单调确认输入校准、单对话 `ConversationHandle.whenIdle()` 及三语言架构与公开导出卫生收口（tag `v0.19.0`，升版 11 项共同 Schema）。
- **历史基线（`0.18.0`）**　完成五大支柱三语言齐平交付：（1）子对话 `model`/`effort` 全生命周期控制（共享 `resolveInitialBinding` 与三语言运行期/观察层 `resolveEffectiveEffort` 单源真相、`CreateConversationOptions`/`conversation_spawn`/`resolveSpawn`/`conversation_observe` 齐平、`wait_for_round` 收紧为 `hasInterruptiveBoundary() || wakeableInbox`、专用不唤醒 `paused`/零幽灵轮/双表面校验 `conversations.configure()`、受控可选第 7 内置工具 `conversation_configure`［`Profile.delegation.allowConfigure` 默认 `false`］及第 18 类 WatchEvent `conversation_binding`）；（2）跨协议与同键换网关热切上下文加固（非合成助手持久化 `modelBindingHash`、`ModelPayload` 透传 `(activeModelKey, activeModelBindingHash)`、全三协议含 `chat-completions` 同源门控与空助手步跳过、共享 L2 `llm/projection` 四步管线序新增确定性 `buildProtocolToolIdMap` 与 `sanitizeWireToolArguments`、同轮工具循环中途实际换路由单次非授权 `route_handoff` 边界）；（3）P0 1M 长上下文推理模型压缩恢复闭环（`Profile.context.compaction.{maxOutputTokens, effort}` 与手动 `compact()` 齐平、移除 `4096` 硬锁与盲目继承主对话 `effort`、收紧零散文 `isContextOverflow`、统一发前 `400 context-overflow` 与主采样上游溢出单次 `BlockingCompact` 全新 `request:<newRef>` 重发、封闭 `compaction_settled`［含 `stop-length`］、及基于侧车索引 TS v5 / Py & Rust v8 的 O(1) 同分支/同路由/同压缩视图向上动态输入校准）；（4）`updateSurface` 仅保护活跃分支与排队工作（O(1) `surfaceShrunk` 快路径）与三语言统一 `Session.rewind()` `ensureCompatible()` + 目标分支完整性/漂移门禁（`409 implementation-incompatible`）；（5）根规格去实现细节化与滞后规格/文档清零（tag `v0.18.0`，沿用 `SESSION_SCHEMA_VERSION = 6`，升版 10 项共同 Schema）。
- **历史基线（`0.17.0`）**　完成全三协议共享 L2 `llm/projection` 合成消息/Layer 7 线层 `user` 投影、第 6 个内置委派工具 `conversation_close` 与 3 档单调粘性挂载、根对话存活不变量（持久化 `rootConversationId`、拒收 `ephemeral` 根、`409 cannot-close-root`、全路径前台回归）、三语言统一收敛式子树关闭与引用计数 `closingConversations` 屏障（含 `ephemeral` 自动关闭清理齐平与 TS `conversations.close()`/`cancel()` 对齐）、`acceptsSend`/`closedAt` 与纯结构化 `target-closed` 有界回执，以及 Rust `Cargo.toml` 可组合 `reqwest` `default-tls`/`rustls-no-provider` 特性门控（tag `v0.17.0`，沿用 `SESSION_SCHEMA_VERSION = 6`，升版 5 项共同 Schema）。
- **历史基线（`0.16.0`）**　完成 L2 `llm/` 解耦式架构重构（纯 `sse`/`usage`/`wire` 与三协议纯同步解码器）、全三协议第三方中转兼容升级（纯 BYOK、零 Gemini 特例、无非流式回退）与无散文封闭 16 枚举 `invalid-stream` `details.reason` 白名单（tag `v0.16.0`，沿用 `SESSION_SCHEMA_VERSION = 6`，升版 2 项共同 Schema）。
- **历史基线（`0.15.0`）**　彻底修复 P0 历史 `toolCalls[].arguments` 4,096 字符硬切与 Anthropic 回放静默退化 `{}` 缺陷，并将工具输出/`read_artifact` 截断升级为 **10% 模型上下文比例自适应兜底**（tag `v0.15.0`，沿用 `SESSION_SCHEMA_VERSION = 6`，升版 3 项共同 Schema）。
- **历史基线（`0.14.0`）**　升级 **`model-catalog@0.6.0`** 落地单逻辑 Provider 多协议模型级可选接入覆写（`provider.models[]` 支持可选 `type`/`auth`/`baseUrl`/`endpoint`/`outputLimitField`、幂等 `resolveEffectiveProvider` 剥离 5 键保障 `validateProvider(eff)` 与自定义装饰器改写保真、单协议 `model_binding_hash` 按位零漂移、`updateSurface` 头名大小写规范归一与全五类采样有效凭据路由）（tag `v0.14.0`，沿用 `SESSION_SCHEMA_VERSION = 6`）。
- **历史基线（`0.13.0`）**　补齐长跑模型容错、结构化无散文传输诊断与企业内网代理能力：`Profile.limits.modelRetry`（默认开启 `maxAttempts: 4` / 等幅抖动退避，覆盖 `turn`/`sideband`/`probe`/`compaction`/`recall` 封闭 4 码可重试集、`cancel > interrupt > turnDurationMs > stream-idle-timeout` 抢占优先级、0ms 睡眠抢占、凭据轮换与多尝试部分 `usage` 保真，排除 `implementationHash` v6 零 `409`）、零依赖 HTTP `Retry-After` 解析、按码白名单 `publicDiagnostics` 落盘无散文 `details.transport`/`incomplete-stream`/`stream-idle-timeout`/`rate-limit`/2xx `invalid-stream` 与**默认零 `stderr`**（清零 Rust `llm/` 全部 `unsafe`）、**17 事件 `WatchStream`**（新增 **`attempt_retry`**、对齐三语言 `delta` 与 `turn_failed.details`、三语言 15 码读时 `modelRetryable` 投影），以及 **`DefaultProtocol` 原生可选代理配置**（默认直连 `none`/`no_proxy`，支持 `none`/`env`/`custom` 与统一 `noProxy` 匹配、凭据脱敏防泄露）（tag `v0.13.0`，沿用 `SESSION_SCHEMA_VERSION = 6`）。
- **历史基线（`0.12.0`）**　16 事件 `WatchStream`（新增步级实时 `usage`、增强 `tool` 含 `callId`/`<= 4096 B` 内联 `rawArguments`/`schedule`）、`ToolFact` 可选 `includeArguments`、零盘读 `artifactSource` 与 `ArtifactSlice.source`、三语言 binding-only `followUp` 零幽灵轮次收口与 Rust 全部 46 个公开 `async fn` 编译期 `Send` 守卫（tag `v0.12.0`，沿用 `SESSION_SCHEMA_VERSION = 6`）。
- **历史基线（`0.11.1`）**　补丁修复发布（tag `v0.11.1`）：`openai-responses` 无损 `reasoning_text` 思考通道回放（`reasoningFormat`/`reasoningSummary`）、Layer 7 与全部 6 类 `synthetic: true` 合成工具对线层 `role: "user"` 投影及 D1–D8/D10 三语言协议齐平，共同 Schema 与 `SESSION_SCHEMA_VERSION = 6` 不变。
- **历史基线（`0.11.0`）**　统一内存 **`SkillLoader`**（多根加载、`staticSkills`、`transform`、只读枚举、零依赖防抖目录与附属资源监控、合并单飞 `reload()`、1-to-1 后置原子绑定与 `409 skill-loader-managed`，彻底删除 `.skill-blobs/`、`skills.json`、`refreshOpenSessionSkills` 与 `409 skill-in-use`，新增第 15 类 `WatchStream` 事件 `skills_changed`）、**`Session.updateMetadata`** 原子合并更新（与 `Conversation.metadata` 严格隔离，三语言对齐 `Session.view()` / `rewind()` `forkNode` / `forkSession`）、完整只读轨迹闭环（**`branches()`**、`SessionInspector.turns()`、`turns`/`toolFacts` 全分支 `branchId`、受控验签分片读取 **`readArtifact()`** 与强制递增派生 `INDEX_VERSION`）（tag `v0.11.0`，沿用 `SESSION_SCHEMA_VERSION = 6`）。
- **历史基线（`0.10.1`）**　补丁修复发布（tag `v0.10.1`）：Rust 统一递归按键排序规范 JSON（免疫 Cargo `serde_json/preserve_order` 特性统一，修复 `responseRef` 浅水合 `503 corrupt-session`），共同 Schema 与 `SESSION_SCHEMA_VERSION = 6` 不变。
- **历史基线（`0.10.0`）**　O(working_set) 惰性前缀冷开与可重算 v6 派生索引、`messagesPage`/`toolFactsByRefs`/`messageSummaries`、非阻塞异步冷开/分叉与取消安全、容错 `listSessionSummaries()` 及无锁只读 `inspectSession(sessionId)`（tag `v0.10.0`，沿用 `SESSION_SCHEMA_VERSION = 6`）。
- **历史基线（`0.9.0`）**　独立 `agentskills.io` 解析器、卷级 CAS `.skill-blobs/`、`resolveSpawn` + `inheritSkills`、保 KV Cache `load_skill`、统一终态 `read_artifact`、结构化 `implementation_hash` v6 与 `SESSION_SCHEMA_VERSION = 6`（tag `v0.9.0`）。
- **历史基线（`0.8.0`）**　动态 Host Surface（`updateSurface`）、中性 `toolPool`、统一工具分类、三层会话覆盖栈、Layer 7 `<tool_changes>`、`sideband.toolsMode` 与 `SESSION_SCHEMA_VERSION = 5`（tag `v0.8.0`）。
- **最近带附注 tag 的早期基线**：`0.2.0`（附注 tag `v0.2.0` 指向提交 `ffc4342`）；**首个发布基线**：`0.1.0`（附注 tag `v0.1.0` 指向提交 `4a8f68f`）。
- **许可证与分发范围**：本项目采用 **Apache License 2.0** 许可（见 [LICENSE](../LICENSE)）。

## 版本递增规则

| 变更类型 | 根规格基线（`MAJOR.MINOR.0`） | 四语言包版本（`MAJOR.MINOR.PATCH`） | 共同 Schema 版本 |
|---|---|---|---|
| 单语言内部重构或 bug 修复（根合同不变） | 保持不变 | 仅受影响语言独立递增 `PATCH`（不同语言 `PATCH` 可不一致，但 `MAJOR.MINOR` 与根基线保持一致） | 保持不变 |
| 四语言同步 bug 修复补丁（根合同不变） | 保持不变 | 四语言对齐递增同一 `PATCH`（如 `1.0.1`） | 保持不变 |
| `0.x` 阶段新增公开能力或破坏性变更 | minor | 同步递增 minor | 仅受影响的 schema 递增 minor |
| `1.0.0` 起根合同兼容扩展 | minor（`X.Y.0`） | 四语言同步对齐至新的 `X.Y.0` | 受影响的 schema 递增 minor |
| `1.0.0` 起根合同破坏性变更 | 下一个 major（`X.0.0`） | 四语言同步对齐至新的 `X.0.0` | 受影响的 schema 递增 major |

版本管理约束：

- 已发布的版本号、tag 与归档记录不得原地修改。发现问题需要修正时，必须递增版本号发布新版本，并在 [CHANGELOG](../CHANGELOG.md) 中说明受影响的公开接口、schema、执行语义与升级步骤。
- 开发过程中允许存在未发布的提交；正式发布前需同步对应语言的清单文件（`typescript/package.json`、`python/pyproject.toml`、`rust/Cargo.toml`、`go/go.mod`、`go/mcp/go.mod`、`go/go.work`）、锁文件（`package-lock.json`、`uv.lock`、`Cargo.lock`）、根 `README.md` 与 `README.zh-CN.md` 版本映射表及 `CHANGELOG.md`。
- 发布标签约定：
  - **四语言对齐发布**（根规格基线升版或四语言统一补丁）：在同一发布提交上创建 `vX.Y.Z`、`go/vX.Y.Z` 与 `go/mcp/vX.Y.Z`（例如 `v1.1.0`、`go/v1.1.0`、`go/mcp/v1.1.0`）。
  - **单语言独立补丁发布**（根规格未变，仅某语言递增 `PATCH`）：按目录前缀打标 `typescript/vX.Y.Z`、`python/vX.Y.Z`、`rust/vX.Y.Z` 或 `go/vX.Y.Z` + `go/mcp/vX.Y.Z`，由 [.github/workflows/release.yml](../.github/workflows/release.yml) 仅针对对应语言执行验证与私有发布。
- 应用声明的业务内容版本（`contentVersion`）、`implementationHash` 以及单语言内部 JSONL 的 `version` 字段均与包版本和共同 schema 版本相互独立。

## 发布前检查清单

所有发布前检查必须在干净工作树上执行（`git status --short` 输出为空）：

### 1. 版本基线与五目录 OpenSpec 严格校验

```sh
git status --short
python/.venv/bin/python scripts/check-release.py --tag v2.0.1
for directory in . typescript python rust go; do
  (cd "$directory" && openspec validate --all --strict --no-interactive)
done
```

### 2. 四语言全量测试与源码外包消费验证

```sh
cd typescript && PATH=/opt/homebrew/bin:$PATH npm test && PATH=/opt/homebrew/bin:$PATH npm run check && PATH=/opt/homebrew/bin:$PATH npm run test:package
cd ../python && .venv/bin/python -m pytest -q tests
cd ../python && .venv/bin/python scripts/check-package.py
cd ../python && .venv/bin/python scripts/check-package.py --mcp
cd ../rust && cargo test --locked && cargo test --locked --all-features
cd ../rust && ../python/.venv/bin/python scripts/check-package.py
cd ../go && GOWORK=off GOTOOLCHAIN=local go vet ./... && GOWORK=off GOTOOLCHAIN=local go test -race -count=1 ./...
cd ../go && GOTOOLCHAIN=local go vet ./mcp/... && GOTOOLCHAIN=local go test -race -count=1 ./mcp/...
cd ../go && GOWORK=off GOTOOLCHAIN=local GOOS=linux GOARCH=amd64 go build ./... && GOWORK=off GOTOOLCHAIN=local GOOS=windows GOARCH=amd64 go build ./...
cd ../go && python3 scripts/check-package.py --mcp
```

### 3. 参考 HTTP 交付层跨语言对照

```sh
cd typescript && PATH=/opt/homebrew/bin:$PATH npm run build
cd ../rust && cargo build --locked --example http_server
cd .. && PATH=/opt/homebrew/bin:$PATH python3 scripts/check-http-contract.py python typescript rust
```

Go 最小标准库 HTTP/SSE 参考服务端（`go/examples/http_server`）已包含在步骤 2 的 `go test -race -count=1 ./...` 中。

### 4. 构建正式分发产物并计算摘要

正式构建不得对 `cargo package` 传递 `--allow-dirty`：

```sh
mkdir -p dist/sdk
PATH=/opt/homebrew/bin:$PATH npm pack ./typescript --pack-destination dist/sdk
python/.venv/bin/python -m build python --outdir dist/sdk
cargo package --manifest-path rust/Cargo.toml --locked
cp rust/target/package/solaris-agent-*.crate dist/sdk/
shasum -a 256 dist/sdk/*
```

构建核验结束后，执行 `cargo clean --manifest-path rust/Cargo.toml` 清理本地编译产物。正式打标发布时，在同一发布提交上创建附注标签 `v2.0.0`、`go/v2.0.0` 与 `go/mcp/v2.0.0`（后续单语言独立补丁使用 `<lang>/vX.Y.Z`）。

## 发布记录

### v2.0.0 四语言对齐正式发布（2026-12-19，tag `v2.0.0`、`go/v2.0.0`、`go/mcp/v2.0.0`）

| 项目 | 记录 |
|---|---|
| 根基线与语言包版本 | 根规格基线与 TypeScript、Python、Rust、Go（`/v2` SIV：`github.com/LordCasser/solaris-agent/go/v2` 与 `.../go/mcp/v2`）同步对齐为 **`2.0.0`**；主版本破坏性架构清理：升级 `SESSION_SCHEMA_VERSION = 8`、`implementationHash` v8（`maxOpenChildren`）、侧车派生索引（TS `8` / Py, Rust, Go `10`），彻底移除 `recall` 内部 LLM 合成与 `ModelErrorPurpose` `"recall"` |
| 共同 Schema 版本 | 升版 9 项共同 Schema 至 **`2.0.0`**（`context-compaction`、`tool-conversations`、`session-configuration`、`timeline-branches`、`async-execution-engine`、`session-service`、`usage-statistics`、`conversation-runtime`、`model-catalog`）；其余 3 项（`conversation-delegation`、`human-interaction`、`sideband-and-collaboration`）维持 **`1.0.0`** |
| 独立审查与四语言验证 | 经独立 `software-architect` 三轮零预设跨语言对抗审查清零全部首轮 `4 P0 / 5 P1 / 4 P2` 与次轮 `3 P1 / 3 P2` 获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**（全四语言锁定同一黄金游标 `rc1.Rz11czeiLupTDk5MIfq52A.XkVpuNpSv34.16.8`、5 项分词与 6 项 3 文档 BM25F 整数得分向量）：TypeScript **578/578** + `npm run check` + `npm run test:package`（`2.0.0`, 300 entries, 8 prompts, 4 段 README strict TS）；Python **512 passed + 249 subtests** + `uv lock --check` + `solaris_agent-2.0.0-py3-none-any.whl`（core & `--mcp`, 157 entries, 8 prompts，核心 `dependencies = []`）；Rust `-D warnings` 下 `--no-default-features` **551** / `--locked --all-targets` **551** / `--locked --all-features` **553**（0 warnings，`llm/` 与 `recall.rs` 0 `unsafe`）+ `solaris-agent-2.0.0.crate`（243 entries, `default + preserve_order`，已清理 `rust/target`）；Go 全 26 核心包 + `go/mcp/v2` `-race`/`go vet`/Linux+Windows 双平台交叉编译 + `check-package.py --mcp`（`module=github.com/LordCasser/solaris-agent/go/v2 version=v2.0.0`）；四语言参考 `examples/http_server` 编译/导入全绿；`scripts/check-release.py --tag v2.0.0` 与五目录 `openspec validate --all --strict`（18/18）全通过 |
| 交付状态 | 归档 [2026-12-19-optimize-recall-context-and-pagination](../openspec/changes/archive/2026-12-19-optimize-recall-context-and-pagination/proposal.md)；附注标签 `v2.0.0`、`go/v2.0.0`、`go/mcp/v2.0.0` 推送至公开仓库 `LordCasser/solaris-agent`，由自动化流水线发布至 npm / PyPI / crates.io / Go Module Proxy 与 GitHub Releases |

### v1.5.0 四语言对齐正式发布（2026-12-17，tag `v1.5.0`、`go/v1.5.0`、`go/mcp/v1.5.0`）

| 项目 | 记录 |
|---|---|
| 根基线与语言包版本 | 根规格基线与 TypeScript、Python、Rust、Go（`go` 与 `go/mcp`）同步对齐为 **`1.5.0`**；零破坏性变更，沿用 `SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7（既有 `1.0.0`–`1.4.0` 数据卷零迁移） |
| 共同 Schema 版本 | 完全后向兼容升级 **`async-execution-engine@1.2.0`**（活跃流式采样显式取消/`terminate` 落盘有界展示专用 `TurnRecord.partialOutput`、`64 KiB` text / `32 KiB` reasoning / `64` 块独立配额防 `413`、严格隔离模型上下文与压缩视图、重试/`interrupt`/纯工具流/零增量/旁路/`recover()`/`close()` 排除）及 **`session-service@1.4.0`**（暖/冷/`SessionInspector` `turns()` 深拷贝透传、`afterMessageIndex` O(1) 原位分页回放、`forkSession`/`rewind` 分支一致与轻量 `WatchEvent(turn_cancelled)`）；其余 10 项共同 Schema 维持不变 |
| 独立审查与四语言验证 | 经多轮独立 `software-architect`（含全新零预设深度对抗审查 3 轮闭环）清零全部机制与结构缺陷获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**：TypeScript **570/570** + `npm run check` + `npm run test:package`（`1.5.0`, 302 entries）；Python **503 passed + 249 subtests** + `uv lock --check` + `solaris_agent-1.5.0-py3-none-any.whl`（core & `--mcp`, 156 entries）；Rust **537**（`--no-default-features` / `--locked --all-targets`）& **539**（`--all-features`，`-D warnings` 0 warnings）+ `solaris-agent-1.5.0.crate`（242 entries, `default + preserve_order`，已清理 `rust/target`）；Go 全 24 核心包 + `go/mcp` `-race`/`go vet`/Linux+Windows 双平台交叉编译 + `check-package.py --mcp`（`v1.5.0`）；`scripts/check-release.py --tag v1.5.0` 与五目录 `openspec validate --all --strict`（18/18）全通过 |
| 交付状态 | 归档 [2026-12-17-clarify-cancelled-turn-partial-output-replay](../openspec/changes/archive/2026-12-17-clarify-cancelled-turn-partial-output-replay/proposal.md)；附注标签 `v1.5.0`、`go/v1.5.0`、`go/mcp/v1.5.0` 推送至公开仓库 `LordCasser/solaris-agent`，由自动化流水线发布至 npm / PyPI / crates.io / Go Module Proxy 与 GitHub Releases |

### v1.4.0 四语言对齐正式发布（2026-12-15，tag `v1.4.0`、`go/v1.4.0`、`go/mcp/v1.4.0`）

| 项目 | 记录 |
|---|---|
| 根基线与语言包版本 | 根规格基线与 TypeScript、Python、Rust、Go（`go` 与 `go/mcp`）同步对齐为 **`1.4.0`**；沿用 `SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7（既有 `1.0.0`–`1.3.0` 数据卷零迁移） |
| 共同 Schema 版本 | 兼容升级 **`model-catalog@1.2.0`**（SSE 结构化 `provider_protocol_error` 识别、正交 `ModelError.raw` / `UpstreamRawError` 原始错误直传与 `openai-responses` 函数工具显式 `"strict": false`）、**`async-execution-engine@1.1.0`**（全五类用途锁外 `modelErrorPolicy` 与硬上限/抢占/fail-closed 隔离）及 **`session-service@1.3.0`**（`AgentServerOptions.modelErrorPolicy` 纯运行态配置与 `AttemptRetryWatchEvent.code: string` 诚实上报；兼容性说明见 [CHANGELOG](../CHANGELOG.md)）；其余 9 项共同 Schema 维持不变 |
| 独立审查与四语言验证 | 经独立 `software-architect` 两轮跨语言对抗审查清零全部 `1 P0 / 4 P1 / 5 P2` 获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**：TypeScript **551/551** + `npm run check` + `npm run test:package`（`1.4.0`, 300 entries）；Python **486 passed + 249 subtests** + `uv lock --check` + `solaris_agent-1.4.0-py3-none-any.whl`（core & `--mcp`, 155 entries）；Rust **510**（`--no-default-features` / `--locked --all-targets`）& **512**（`--all-features`，`-D warnings` 0 warnings）+ `solaris-agent-1.4.0.crate`（240 entries, `default + preserve_order`，已清理 `rust/target`）；Go 全 24 核心包 + `go/mcp` `-race`/`go vet`/Linux+Windows 双平台交叉编译 + `check-package.py --mcp`（`v1.4.0`）；`scripts/check-release.py --tag v1.4.0` 与五目录 `openspec validate --all --strict`（18/18）全通过 |
| 交付状态 | 归档 [2026-12-15-v1-4-0-unified-model-error-handling](../openspec/changes/archive/2026-12-15-v1-4-0-unified-model-error-handling/proposal.md)；附注标签 `v1.4.0`、`go/v1.4.0`、`go/mcp/v1.4.0` 推送至公开仓库 `LordCasser/solaris-agent`，由自动化流水线发布至 npm / PyPI / crates.io / Go Module Proxy 与 GitHub Releases |

### v1.3.0 四语言对齐正式发布（2026-12-12，tag `v1.3.0`、`go/v1.3.0`、`go/mcp/v1.3.0`）

| 项目 | 记录 |
|---|---|
| 根基线与语言包版本 | 根规格基线与 TypeScript、Python、Rust、Go（`go` 与 `go/mcp`）同步对齐为 **`1.3.0`**；沿用 `SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7（既有 `1.0.0`–`1.2.0` 数据卷零迁移） |
| 共同 Schema 版本 | 以 1.x 行为收敛例外升级 **`tool-conversations@1.3.0`**（6,144 字节有界 `<deferred_tools>` 目录与单条 256 字节单行描述截断、平铺 LLM Provider 兼容 `search_tools` 参数 Schema、发现与准入分离、四语言实时重算有效延迟池、工具/技能共享确定性排序、Journal 显式 `admitted` 推导、`recall` 合成无工具对齐与四语言统一指引；例外原因与升级路径见 [CHANGELOG](../CHANGELOG.md)）；其余 11 项共同 Schema 维持不变（`session-service@1.2.0`、`model-catalog@1.1.0`，其余 9 项 `@1.0.0`） |
| 独立审查与四语言验证 | 经独立 `software-architect` 跨语言对抗审查与复审清零全部 `2 P1 / 2 P2` 获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**：TypeScript **536/536** + `npm run check` + `npm run test:package`（`1.3.0`, 298 entries）；Python **462 passed + 249 subtests** + `uv lock --check` + `solaris_agent-1.3.0-py3-none-any.whl`（default & `--mcp`, 154 entries）；Rust **493/495**（default / `--features mcp`）+ `solaris-agent-1.3.0.crate`（238 entries, `default + preserve_order`，已清理 `rust/target`）；Go 全 23 核心包 + `go/mcp` `-race`/`go vet`/Linux+Windows 双平台交叉编译 + `check-package.py --mcp`（`v1.3.0`）；`scripts/check-release.py --tag v1.3.0` 与五目录 `openspec validate --all --strict` 全通过 |
| 交付状态 | 归档 [2026-12-12-separate-discovery-and-admission](../openspec/changes/archive/2026-12-12-separate-discovery-and-admission/proposal.md)；附注标签 `v1.3.0`、`go/v1.3.0`、`go/mcp/v1.3.0` 推送至公开仓库 `LordCasser/solaris-agent`，由自动化流水线发布至 npm / PyPI / crates.io / Go Module Proxy 与 GitHub Releases |

### v1.2.0 四语言对齐正式发布（2026-12-09，tag `v1.2.0`、`go/v1.2.0`、`go/mcp/v1.2.0`）

| 项目 | 记录 |
|---|---|
| 根基线与语言包版本 | 根规格基线与 TypeScript、Python、Rust、Go（`go` 与 `go/mcp`）同步对齐为 **`1.2.0`**；零破坏性变更，沿用 `SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7 |
| 共同 Schema 版本 | 兼容升级 **`session-service@1.2.0`**（事件类型过滤 `includeTypes`/`excludeTypes`、可选无损按对话流因果屏障 `coalesceDeltas`、两级有界队列配置 `AgentServerOptions.watch` + `WatchOptions`、`ConversationHandle.watch` 齐平与 `lastCommitSeq` 统一交付语义）；其余 11 项共同 Schema 维持不变（`model-catalog@1.1.0`，其余 10 项 `@1.0.0`） |
| 独立审查与四语言验证 | 经独立 `software-architect` 跨语言对抗审查与复审清零全部 `3 P1 / 3 P2` 获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**：TS **530/530** + `npm run check` + `npm run test:package`（`1.2.0`, 298 entries）；Python **459 passed + 249 subtests** + `uv lock --check` + `solaris_agent-1.2.0-py3-none-any.whl`（core & `--mcp`）；Rust **488/488/490**（`-D warnings`, `0 unsafe`）+ `solaris-agent-1.2.0.crate`（237 entries, `default + preserve_order`, 已清理 `rust/target`）；Go 全 23 核心包 + `go/mcp` `-race`/`go vet`/双平台交叉编译 + `check-package.py --mcp`（`v1.2.0`）；`scripts/check-release.py --tag v1.2.0` 与五目录 `openspec validate --all --strict` 全通过 |
| 交付状态 | 归档 [2026-12-09-v1-2-0-watch-stream-decoupling-and-configuration](../openspec/changes/archive/2026-12-09-v1-2-0-watch-stream-decoupling-and-configuration/proposal.md)；附注标签 `v1.2.0`、`go/v1.2.0`、`go/mcp/v1.2.0` 推送至公开仓库 `LordCasser/solaris-agent`，由自动化流水线发布至 npm / PyPI / crates.io / Go Module Proxy 与 GitHub Releases |

### v1.1.1 公开开源正式发布（2026-12-07，tag `v1.1.1`、`go/v1.1.1`、`go/mcp/v1.1.1`）

| 项目 | 记录 |
|---|---|
| 根基线与语言包版本 | 根规格基线维持 **`1.1.0`**（全部 12 项共同 Schema 不变），TypeScript、Python、Rust、Go（`go` 与 `go/mcp`）四语言包同步递增补丁至 **`1.1.1`** |
| 许可证 | **Apache License 2.0**（官方逐字 `LICENSE` 同步至 6 处路径，四语言清单与发布检查全面声明 `Apache-2.0`） |
| 公共生态分发渠道 | **npm**：`solaris-agent@1.1.1`（OIDC Trusted Publishing + SLSA Provenance）；**PyPI**：`solaris-agent==1.1.1`（OIDC Trusted Publishing + PEP 740 数字证明）；**crates.io**：`solaris-agent 1.1.1`；**Go Module Proxy**：`github.com/LordCasser/solaris-agent/go@v1.1.1` 与 `go/mcp@v1.1.1`；同时保留 GitHub Release 制品校验与 GitHub Packages `@lordcasser/solaris-agent` 镜像 |
| 交付状态 | 附注标签 `v1.1.1`、`go/v1.1.1`、`go/mcp/v1.1.1` 已推送至公开仓库 `LordCasser/solaris-agent`，四语言公开发布流水线与公共包生态全部验证生效 |

### v1.1.0 四语言对齐发布（2026-12-07，tag `v1.1.0`、`go/v1.1.0`、`go/mcp/v1.1.0`）

| 项目 | 记录 |
|---|---|
| 根基线与语言包版本 | 根规格基线与 TypeScript、Python、Rust、Go（主模块 `github.com/LordCasser/solaris-agent/go` 与独立可选子模块 `github.com/LordCasser/solaris-agent/go/mcp`）同步对齐为 **`1.1.0`**；零破坏性变更，沿用 `SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7 |
| 共同 Schema 版本 | 兼容升级 **`session-service@1.1.0`** 与 **`model-catalog@1.1.0`**（有界 `<= 4096 B` 未脱敏 `upstream.message` 持久化透传、非 2xx `64 KiB` 读体上限与截断 JSON 守卫、HTTP `status`/`upstream.{type,code}` 保留及 `GENERIC_OVERFLOW_ERROR_TYPES` 增补 `"invalid_request"`）；其余 10 项共同 Schema 维持 **`1.0.0`** |
| Go SDK 新增内容与独立审查 | 原生 Go 1.24.0 SDK（零 `unsafe`、最小四项核心依赖 + 独立可选 `go/mcp` 官方 SDK 子模块、11 个不透明根句柄、Go 编译器强封装 6 层无环 `go/internal/` DAG、跨平台 `flock`/`LockFileEx` 双粒度锁、Schema v7 日志与侧车索引、三内置流协议、Layers 1–5 完整运行时与最小标准库 `examples/http_server`）；经 3 轮独立 `software-architect` 审查获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，完成 `d5e01f2d` 专项 8 项、四分区深度审计 83 项及 `v1.1.0` 发布前独立审查全部 14 项 + 3 项跨语言补齐清零 |
| 四语言验证覆盖 | 全四语言通过 `v1.1.0` 上游诊断/溢出与发布前审查回归、`v1.0.0` 审查 12 项回归及源码外打包消费：TS **514/514** + 4 段 README strict 编译；Python **445 passed + 249 subtests** + `solaris_agent-1.1.0-py3-none-any.whl`；Rust **469/469/471**（`-D warnings`, `0 unsafe` in `llm/`）+ `solaris-agent-1.1.0.crate`（236 entries + 2 README quickstarts）；Go 全核心包 + `go/mcp` `-race`/`staticcheck` 0 findings/`linux`+`windows` 交叉编译 + `check-package.py --mcp`（`v1.1.0` 含 README 编译） |
| 交付状态 | 附注标签 `v1.1.0`、`go/v1.1.0`、`go/mcp/v1.1.0` 已推送至私有仓库 `LordCasser/solaris-agent`（保持 `PRIVATE`）；私有 GitHub Release 与私有 GitHub Packages npm 包 `@lordcasser/solaris-agent@1.1.0` 由 `release.yml` 自动验证发布 |

### v1.0.0 正式稳定主版本发布（2026-12-05，tag `v1.0.0`）

| 项目 | 记录 |
|---|---|
| 整体与语言包版本 | 整体、TypeScript、Python、Rust 均为 **`1.0.0`**（首个稳定主版本 GA；100% 承继 `0.20.0` 冻结公开 API、严格 6 层无环 DAG、`SESSION_SCHEMA_VERSION = 7`、`implementationHash` v7 与侧车索引 TS v7 / Py & Rust v9，与 `0.19.0` / `0.20.0` 卷 100% 兼容；零新增第三方依赖，`python/pyproject.toml` `dependencies = []`，Rust `llm/` 零 `unsafe`，三语言 6 层 DAG 0 向上/0 SCC） |
| 晋升 `1.0.0` 的全部 12 项共同 schema | `conversation-runtime@1.0.0`、`conversation-delegation@1.0.0`、`async-execution-engine@1.0.0`、`session-service@1.0.0`、`session-configuration@1.0.0`、`tool-conversations@1.0.0`、`model-catalog@1.0.0`、`sideband-and-collaboration@1.0.0`、`context-compaction@1.0.0`、`human-interaction@1.0.0`、`timeline-branches@1.0.0`、`usage-statistics@1.0.0` |
| 文档与发布自动化 | 根仓库与三语言分包提供默认英文 `README.md` + 简体中文 `README.zh-CN.md` 与 3 张矢量架构图（`docs/diagrams/`）；新增私有发布流水线 [.github/workflows/release.yml](../.github/workflows/release.yml)，推送 `v*` tag 自动产出并发布私有 GitHub Release（`.tgz` / `.whl` / `.tar.gz` / `.crate` / `SHA256SUMS.txt`）与私有 GitHub Packages npm 包 `@lordcasser/solaris-agent@1.0.0` |
| 交付状态 | 附注 tag `v1.0.0` 已推送至私有仓库 `LordCasser/solaris-agent`（保持 `PRIVATE`）；私有 GitHub Release 与私有 GitHub Packages 由 `release.yml` 自动验证发布 |

| 语言验证 | 单元测试 / 集成测试 | 源码外分发产物消费验证 |
|---|---|---|
| TypeScript（Node >= 24） | `npm run check` + `npm test`：**494 / 494 通过**（140 文件 0 向上/0 SCC） | `npm run test:package`：PASS（`1.0.0`, 298 entries, 8 prompts，ESM + 严格 TS `@ts-expect-error` 负向与导出零泄漏校验） |
| Python（3.12 & 3.15） | Python 3.12.12 与 `.venv` 全量 `pytest`：**420 passed, 249 subtests passed**（`dependencies = []`，133 模块 0 向上/0 SCC/L1 零 I/O） | `.venv/bin/python scripts/check-package.py`：OK（`solaris_agent-1.0.0-py3-none-any.whl`, 153 entries, 8 prompts；`uv lock --check` 通过） |
| Rust | `RUSTFLAGS="-D warnings" cargo test --no-default-features`：**452 passed**；`--locked --all-targets`：**452 passed, 0 warnings**；`--all-features`：**454 passed, 0 warnings**（`rust/src/llm/` 零 `unsafe`、0 `surface -> storage`、0 SCC） | `python3 rust/scripts/check-package.py`：OK（`solaris-agent-1.0.0.crate`, 233 entries, 8 prompts，`default + preserve_order` 双模式 + 全 7 项负向冻结编译校验通过；已清理 `rust/target`） |

### v0.20.0 本地发布基线（2026-12-05）

| 项目 | 记录 |
|---|---|
| 整体与语言包版本 | 整体、TypeScript、Python、Rust 均为 `0.20.0`（Pre-1.0 公开 API 冻结、跨语言边界收口、结构重构与全量文档刷新专版；沿用 `SESSION_SCHEMA_VERSION = 7` 与按位稳定 `implementationHash` v7 直接兼容 `v0.19.0` 卷，TS 侧车索引递进至 v7 `journal-dense-v7` 自动重建，Python/Rust 维持 v9；核心零新增第三方依赖，`python/pyproject.toml` `dependencies = []`，Rust `llm/` 零 `unsafe`，全三语言严格保持 6 层 0 向上依赖 / 0 SCC） |
| 升版的 8 项共同 schema | `conversation-runtime@0.12.0`、`conversation-delegation@0.12.0`、`async-execution-engine@0.8.0`、`session-service@0.17.0`、`session-configuration@0.10.0`、`tool-conversations@0.16.0`、`model-catalog@0.12.0`、`sideband-and-collaboration@0.6.0` |
| 维持原版的 4 项共同 schema | `context-compaction@0.4.0`、`human-interaction@0.1.0`、`timeline-branches@0.7.0`、`usage-statistics@0.4.0` |
| 规格与代码独立审查 | 根规格在编码前经独立 `software-architect` 2 轮对抗审查清零全部 `3 P0 / 5 P1 / 2 P2` 获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**；三语言实现各经独立架构师 2–3 轮深度对抗审查与跨语言横向排雷（含 unwinding `paused` driver 静默等待 + Python `asyncio.shield` 取消安全、非活跃态 `Joint Preflight` 零绑定泄漏、全热路径 `loadDelegations` 零历史已结案委派 `pread`、G1 真实线层键 `reasoningEffort` 校验与冷重开验证、并发 `session.close()` 唤醒与全套负向冻结校验）全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`** |
| 交付状态 | 附注 tag `v0.20.0`（归档 [2026-12-05-v0-20-0-pre-1-0-api-freeze-and-structural-refactor](../openspec/changes/archive/2026-12-05-v0-20-0-pre-1-0-api-freeze-and-structural-refactor/proposal.md)）；私有 registry 上传待执行 |

| 语言验证 | 单元测试 / 集成测试 | 源码外分发产物消费验证 |
|---|---|---|
| TypeScript（Node >= 24） | `npm run check` + `npm test`：**494 / 494 通过**（140 文件 0 向上/0 SCC） | `npm run test:package`：PASS（`0.20.0`, 297 entries, 8 prompts，ESM + 严格 TS `@ts-expect-error` 负向与导出零泄漏校验） |
| Python | `.venv/bin/python -m pytest -q tests`：**420 passed, 249 subtests passed**（`dependencies = []`，133 模块 0 向上/0 SCC/L1 零 I/O） | `.venv/bin/python scripts/check-package.py`：OK（`solaris_agent-0.20.0-py3-none-any.whl`, 153 entries, 8 prompts；`uv lock --check` 通过） |
| Rust | `RUSTFLAGS="-D warnings" cargo test --no-default-features`：**452 passed**；`--locked --all-targets`：**452 passed, 0 warnings**；`--all-features`：**454 passed, 0 warnings**（`rust/src/llm/` 零 `unsafe`、0 `surface -> storage`、0 SCC） | `python3 rust/scripts/check-package.py`：OK（`solaris-agent-0.20.0.crate`, 233 entries, 8 prompts，`default + preserve_order` 双模式 + 全 7 项负向冻结编译校验通过；已清理 `rust/target`） |

### v0.19.0 本地发布基线（2026-12-05）

| 项目 | 记录 |
|---|---|
| 整体与语言包版本 | 整体、TypeScript、Python、Rust 均为 `0.19.0`（升级至 `SESSION_SCHEMA_VERSION = 7`、结构化 `implementationHash` v7、侧车可丢弃派生 `INDEX_VERSION` 递进至 TS `6` / Python `9` / Rust `9`，核心零新增第三方依赖，`python/pyproject.toml` `dependencies = []`，Rust `llm/` 零 `unsafe`，三语言 6 层 DAG 均保持 `0` 向上依赖、`0` SCC） |
| 升版的 11 项共同 schema | `conversation-runtime@0.11.0`、`async-execution-engine@0.7.0`、`sideband-and-collaboration@0.5.0`、`context-compaction@0.4.0`、`session-service@0.16.0`、`session-configuration@0.9.0`、`tool-conversations@0.15.0`、`timeline-branches@0.7.0`、`model-catalog@0.11.0`、`usage-statistics@0.4.0`、`conversation-delegation@0.11.0` |
| 维持原版的 1 项共同 schema | `human-interaction@0.1.0` |
| 规格与代码独立审查 | 根规格在编码前经独立 `software-architect` 多轮对抗审查获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**；三语言核心实现各经 2–3 轮深度审查全部过审后，又引入独立架构与公有 API 全景审计并实施发布前精修包，随后三语言增量复审与跨语言横向排雷（覆盖嵌套遗留 `subtree-close:*` 残余结算、活态 `forkSession` 相位保真、`whenIdle` 非挂起、`rewind` 分支作用域、纯闭包刷新 `modelDefaults` 代次同步与三协议 `compacted_context_anchor` 统一投影）全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`** |
| 交付状态 | 附注 tag `v0.19.0`（归档 [2026-12-05-v0-19-0-schema-v7-native-events-and-delegated-turns](../openspec/changes/archive/2026-12-05-v0-19-0-schema-v7-native-events-and-delegated-turns/proposal.md)）；私有 registry 上传待执行 |

| 语言验证 | 单元测试 / 集成测试 | 源码外分发产物消费验证 |
|---|---|---|
| TypeScript（Node >= 24） | `npm run check` + `npm test`：**486 / 486 通过**（127 文件 0 向上/0 SCC） | `npm run test:package`：PASS（`0.19.0`, 271 entries, 8 prompts，ESM + 严格 TS 负向/导出零泄漏校验） |
| Python | `.venv/bin/python -m pytest -q tests`：**407 passed, 249 subtests passed**（`dependencies = []`，0 向上/0 SCC） | `.venv/bin/python scripts/check-package.py`：OK（`solaris_agent-0.19.0-py3-none-any.whl`, 141 entries, 8 prompts；`uv lock --check` 通过） |
| Rust | `RUSTFLAGS="-D warnings" cargo test --no-default-features`：**440 passed**；`--locked --all-targets`：**440 passed, 0 warnings**；`--all-features`：**442 passed, 0 warnings**（`rust/src/llm/` 零 `unsafe`、0 `surface -> storage`、0 SCC） | `python3 rust/scripts/check-package.py`：OK（`solaris-agent-0.19.0.crate`, 209 entries, 8 prompts，`default + preserve_order` 双模式验证通过；已清理 `rust/target`） |

### v0.18.0 本地发布基线（2026-12-04）

| 项目 | 记录 |
|---|---|
| 整体与语言包版本 | 整体、TypeScript、Python、Rust 均为 `0.18.0`（沿用 `SESSION_SCHEMA_VERSION = 6`、`MAX_RECORD_BYTES = 1 MiB`，侧车可丢弃派生 `INDEX_VERSION` 递进至 TS `5` / Python `8` / Rust `8` 自动自愈重建保障暖冷开校准等价，零 `implementationHash` v6 漂移，核心零新增第三方依赖，Rust `llm/` 零 `unsafe`） |
| 升版的 10 项共同 schema | `conversation-delegation@0.10.0`、`conversation-runtime@0.10.0`、`tool-conversations@0.14.0`、`async-execution-engine@0.6.0`、`sideband-and-collaboration@0.4.0`、`session-service@0.15.0`、`model-catalog@0.10.0`、`context-compaction@0.3.0`、`session-configuration@0.8.0`、`timeline-branches@0.6.0` |
| 维持原版的 2 项共同 schema | `human-interaction@0.1.0`、`usage-statistics@0.3.0` |
| 规格与代码独立审查 | 根规格在编码前经独立 `software-architect` 2 轮对抗审查清零全部 `4 P0 / 7 P1 / 4 P2` 获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**；三语言实现各经独立架构师 2–3 轮深度对抗审查及跨语言横向排雷（TS 2 轮清零 2 P1 / 2 P2；Python 3 轮清零 2 P1 / 3 P2 + 跨语言 `resolve_effective_effort` 单源收口；Rust 2 轮清零 1 P1 / 3 P2）全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`** |
| 交付状态 | 附注 tag `v0.18.0`（归档 [2026-12-04-v0-18-0-model-lifecycle-cross-protocol-and-compaction](../openspec/changes/archive/2026-12-04-v0-18-0-model-lifecycle-cross-protocol-and-compaction/proposal.md)）；私有 registry 上传待执行 |

| 语言验证 | 单元测试 / 集成测试 | 源码外分发产物消费验证 |
|---|---|---|
| TypeScript（Node >= 24） | `npm run check` + `npm test`：**466 / 466 通过**（含 `v0-18-0-*.test.ts` 13 项对抗与审查回归） | `npm run test:package`：PASS（`0.18.0`, 263 entries, 8 prompts，ESM + 严格 TS 源码外消费校验） |
| Python | `.venv/bin/python -m pytest -q tests`：**353 passed, 249 subtests passed**（`dependencies = []`，含 `test_v0_18_0.py` 23 项对抗与审查回归） | `.venv/bin/python scripts/check-package.py`：OK（`solaris_agent-0.18.0-py3-none-any.whl`, 137 entries, 8 prompts；`uv lock --check` 通过） |
| Rust | `RUSTFLAGS="-D warnings" cargo test --no-default-features`：**403 passed**（含 `--lib` 225）；`--locked --all-targets`：**403 passed, 0 warnings**；`--all-features`：**405 passed, 0 warnings**（`rust/src/llm/` 零 `unsafe`） | `python3 rust/scripts/check-package.py`：OK（`solaris-agent-0.18.0.crate`, 203 entries, 8 prompts，`default + preserve_order` 双模式验证通过；已清理 `rust/target`） |

### v0.17.0 本地发布基线（2026-12-04）

| 项目 | 记录 |
|---|---|
| 整体与语言包版本 | 整体、TypeScript、Python、Rust 均为 `0.17.0`（沿用 `SESSION_SCHEMA_VERSION = 6`、`MAX_RECORD_BYTES = 1 MiB` 与既有派生 `INDEX_VERSION`［TS `4` / Python `7` / Rust `7`］，零 `implementationHash` v6 漂移，核心零新增第三方依赖，Rust `llm/` 零 `unsafe`） |
| 升版的 5 项共同 schema | `model-catalog@0.9.0`、`sideband-and-collaboration@0.3.0`、`conversation-delegation@0.9.0`、`conversation-runtime@0.9.0`、`tool-conversations@0.13.0` |
| 维持原版的 7 项共同 schema | `async-execution-engine@0.5.0`、`context-compaction@0.2.0`、`human-interaction@0.1.0`、`session-service@0.14.0`、`session-configuration@0.7.0`、`timeline-branches@0.5.0`、`usage-statistics@0.3.0` |
| 规格与代码独立审查 | 根规格在编码前经独立 `software-architect` 3 轮对抗审查清零全部 `4 P0 / 5 P1 / 2 P2` 获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**；三语言实现各经独立架构师 2–3 轮深度对抗审查（TS 3 轮清零 Pillar 2 2 P0 / 4 P1 / 2 P2；Python 2 轮清零 Pillar 2 2 P1 / 3 P2；Rust 2 轮清零 Pillar 2 3 P1 / 3 P2，三语言 Pillar 1 共享线层投影及 Rust Pillar 3 TLS 门控首轮均零缺陷）全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`** |
| 交付状态 | 附注 tag `v0.17.0`（归档 [2026-12-04-v0-17-0-wire-projection-and-conversation-close](../openspec/changes/archive/2026-12-04-v0-17-0-wire-projection-and-conversation-close/proposal.md)）；私有 registry 上传待执行 |

| 语言验证 | 单元测试 / 集成测试 | 源码外分发产物消费验证 |
|---|---|---|
| TypeScript（Node >= 24） | `npm run check` + `npm test`：**453 / 453 通过**（含 `v0-17-0-wire-projection.test.ts` 与 `v0-17-0-conversation-close-and-mounting.test.ts` 16 项对抗与竞态回归） | `npm run test:package`：PASS（`0.17.0`, 261 entries, 8 prompts，ESM + 严格 TS 源码外消费校验） |
| Python | `.venv/bin/python -m pytest -q tests`：**330 passed, 249 subtests passed**（`dependencies = []`） | `.venv/bin/python scripts/check-package.py`：OK（`solaris_agent-0.17.0-py3-none-any.whl`, 136 entries, 8 prompts；`uv lock --check` 通过） |
| Rust | `cargo test --no-default-features --lib`：**225 passed** + `--test v0_17_0_*`：**18 passed**（零 panic）；`RUSTFLAGS="-D warnings" cargo test --locked --all-targets`：**391 passed, 0 warnings**；`--all-features`：**393 passed, 0 warnings**（`rust/src/llm/` 零 `unsafe`） | `python3 rust/scripts/check-package.py`：OK（`solaris-agent-0.17.0.crate`, 200 entries, 8 prompts，`default + preserve_order` 双模式验证通过；已清理 `rust/target`） |

### v0.16.0 本地发布基线（2026-12-03）

| 项目 | 记录 |
|---|---|
| 整体与语言包版本 | 整体、TypeScript、Python、Rust 均为 `0.16.0`（沿用 `SESSION_SCHEMA_VERSION = 6`、`MAX_RECORD_BYTES = 1 MiB` 与既有派生 `INDEX_VERSION`［TS `4` / Python `7` / Rust `7`］，零 `implementationHash` v6 漂移，核心零新增第三方依赖，Rust `llm/` 零 `unsafe`） |
| 升版的 2 项共同 schema | `model-catalog@0.8.0`、`session-service@0.14.0` |
| 维持原版的 10 项共同 schema | `conversation-runtime@0.8.0`、`async-execution-engine@0.5.0`、`sideband-and-collaboration@0.2.0`、`context-compaction@0.2.0`、`human-interaction@0.1.0`、`session-configuration@0.7.0`、`tool-conversations@0.12.0`、`timeline-branches@0.5.0`、`usage-statistics@0.3.0`、`conversation-delegation@0.8.0` |
| 规格与代码独立审查 | 根规格在编码前经独立 `software-architect` 2 轮对抗审查清零全部 `8 P0 / 6 P1 / 2 P2` 获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**；三语言实现各经独立架构师 2–3 轮对抗审查与跨语言横向排雷（TS 清零 3 P2 + 跨语言 Responses `matchedToolSlots` 1 P1；Python 清零 5 P1 / 5 P2 含 Unicode/4300 位 `_status_number`、`1e999` 浮点溢出、`matchedToolSlots` 与 `uv.lock`；Rust 清零 4 P1 / 3 P2 含 Responses `resolve_text_event_indices`/`captured_summary_parts`/`item_id` 合并、`attempt.rs` 块校验与 2xx 非 SSE 读中止归因）全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，三语言 6 层 DAG 均保持 `0` 向上依赖、`0` SCC，三协议零横向耦合，`sse` 模块 100% 纯净 |
| 交付状态 | 附注 tag `v0.16.0`（归档 [2026-12-03-v0-16-0-decoupled-tolerant-sse-streaming-and-diagnostics](../openspec/changes/archive/2026-12-03-v0-16-0-decoupled-tolerant-sse-streaming-and-diagnostics/proposal.md)）；私有 registry 上传待执行 |

| 语言验证 | 单元测试 / 集成测试 | 源码外分发产物消费验证 |
|---|---|---|
| TypeScript（Node >= 24） | `npm run check` + `npm test`：**437 / 437 通过**（含 `v0-16-0-tolerant-sse-streaming-and-diagnostics.test.ts` S1–S7 全套纯解码器、真实 HTTP/SSE、`Session.turns()` 持久 `details.reason` 与零耦合检查） | `npm run test:package`：PASS（`0.16.0`, 257 entries, 8 prompts，含 `INVALID_STREAM_REASONS`/`InvalidStreamReason` ESM + 严格 TS 源码外消费校验） |
| Python | `.venv/bin/python -m pytest -q tests`：**318 passed, 249 subtests passed**（`-W error` 下 v0.16.0 22/22 0 warnings，`dependencies = []`） | `.venv/bin/python scripts/check-package.py`：OK（`solaris_agent-0.16.0-py3-none-any.whl`, 134 entries, 8 prompts；`uv lock --check` 通过） |
| Rust | `RUSTFLAGS="-D warnings" cargo test --locked --all-targets --all-features`：**366 passed（218 unit + 148 integration）, 0 failed（0 warnings）**；`--all-targets`：**364 passed（216 unit + 148 integration）, 0 failed（0 warnings）**（`rust/src/llm/` `0` `unsafe`，`sse.rs` 纯 `std`，`0` 新增 crate） | `python3 scripts/check-package.py`：OK（`solaris-agent-0.16.0.crate`, 197 entries, 8 prompts，**`default + preserve_order` 双模式源码外消费通过**；已清理 `rust/target`） |

### v0.15.0 本地发布基线（2026-12-03）

| 项目 | 记录 |
|---|---|
| 整体与语言包版本 | 整体、TypeScript、Python、Rust 均为 `0.15.0`（沿用 `SESSION_SCHEMA_VERSION = 6`、`MAX_RECORD_BYTES = 1 MiB` 与既有派生 `INDEX_VERSION`［TS `4` / Python `7` / Rust `7`］，零 `implementationHash` v6 漂移，核心零新增第三方依赖） |
| 升版的 3 项共同 schema | `tool-conversations@0.12.0`、`conversation-runtime@0.8.0`、`model-catalog@0.7.0` |
| 维持原版的 9 项共同 schema | `async-execution-engine@0.5.0`、`sideband-and-collaboration@0.2.0`、`context-compaction@0.2.0`、`human-interaction@0.1.0`、`session-service@0.13.0`、`session-configuration@0.7.0`、`timeline-branches@0.5.0`、`usage-statistics@0.3.0`、`conversation-delegation@0.8.0` |
| 规格与代码独立审查 | 根规格经独立 `software-architect` 3 轮对抗审查清零全部 `4 P0 / 6 P1 / 3 P2` + `1 P0 / 2 P1 / 1 P2` 获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**；三语言实现各经独立架构师深度对抗审查（Rust 首轮零缺陷直接通过；TS 修复 `recovery.ts` Pass 4b 已 ACK 配对调用防漏投递 P1 + 2 P2 文档同步后二轮通过；Python 修复 `sampling.py`/`dispatch.py` 孤立 `\ud800` 代理对统一净化 P1 + `schedule_projection.py` 显式 `None` 回退 P2 后二轮通过）全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，三语言 6 层 DAG 均保持 `0` 向上依赖、`0` SCC，Rust `llm/` 零 `unsafe` |
| 交付状态 | 附注 tag `v0.15.0`（归档 [2026-12-03-v0-15-0-tool-arguments-integrity-and-context-aware-output-limits](../openspec/changes/archive/2026-12-03-v0-15-0-tool-arguments-integrity-and-context-aware-output-limits/proposal.md)）；私有 registry 上传待执行 |

| 语言验证 | 单元测试 / 集成测试 | 源码外分发产物消费验证 |
|---|---|---|
| TypeScript（Node >= 24） | `npm run check` + `npm test`：**429 / 429 通过**（118 文件 0 向上/0 SCC；含实测三协议 16 KiB/200 KiB `write`/`edit` 保真、`requestBody` 外置重开分叉、`recovery` Pass 4b 回归与并行批次防 `413`） | `npm run test:package`：PASS（`0.15.0`, 253 entries, 8 prompts） |
| Python | `.venv/bin/python -m pytest -q tests`：**296 passed, 249 subtests passed**（`-W error` 下 v0.15.0 10 项 0 warnings；112 模块 0 向上/0 SCC，`dependencies = []`） | `.venv/bin/python scripts/check-package.py`：OK（`solaris_agent-0.15.0-py3-none-any.whl`, 131 entries, 8 prompts；`uv lock --check` 通过） |
| Rust | `RUSTFLAGS="-D warnings" cargo test --locked --all-targets --all-features`：**333 passed（202 unit + 131 integration）, 0 failed（0 warnings）**；`--all-targets`：**331 passed（200 unit + 131 integration）, 0 failed（0 warnings）**（`rust/src/llm/` `0` `unsafe`，`0` 新增 crate，0 向上/0 SCC） | `python3 scripts/check-package.py`：OK（`solaris-agent-0.15.0.crate`, 193 entries, 8 prompts，**`default + preserve_order` 双模式源码外消费通过**；已清理 `rust/target`） |

### v0.14.0 本地发布基线（2026-12-03）

| 项目 | 记录 |
|---|---|
| 整体与语言包版本 | 整体、TypeScript、Python、Rust 均为 `0.14.0`（沿用 `SESSION_SCHEMA_VERSION = 6` 与既有派生 `INDEX_VERSION`［TS `4` / Python `7` / Rust `7`］，既有单协议 `model_binding_hash` 按位零漂移，核心零新增第三方依赖） |
| 升版的 1 项共同 schema | `model-catalog@0.6.0` |
| 维持原版的 11 项共同 schema | `conversation-runtime@0.7.0`、`async-execution-engine@0.5.0`、`sideband-and-collaboration@0.2.0`、`context-compaction@0.2.0`、`human-interaction@0.1.0`、`session-service@0.13.0`、`session-configuration@0.7.0`、`tool-conversations@0.11.0`、`timeline-branches@0.5.0`、`usage-statistics@0.3.0`、`conversation-delegation@0.8.0` |
| 规格与代码独立审查 | 根规格与三语言实现均经独立 `software-architect` 对抗审查**首轮一次性全部达到 `APPROVED (0 P0 / 0 P1 / 0 P2)`**（覆盖显式 `null` 全键拒收、TS TOCTOU 防护、跨协议 `outputLimitField` 重置、第 7/9 步跨层 `auth.header` 冲突检查、`validateProvider(eff)` 与装饰器运行时改写保真、单协议锚定 `model_binding_hash` 按位零漂移、`updateSurface` 头名大小写规范归一、全五类采样有效 `credentialRef` 路由、真实多协议路由器与同 Provider 共享 `wireModelId` 派发）；三语言 6 层 DAG 均保持 `0` 向上依赖、`0` SCC，Rust `llm/` 零 `unsafe` |
| 交付状态 | 附注 tag `v0.14.0`（归档 [2026-12-03-v0-14-0-multi-protocol-provider-model-overrides](../openspec/changes/archive/2026-12-03-v0-14-0-multi-protocol-provider-model-overrides/proposal.md)）；私有 registry 上传待执行 |

| 语言验证 | 单元测试 / 集成测试 | 源码外分发产物消费验证 |
|---|---|---|
| TypeScript（Node >= 24） | `npm run check` + `npm test`：**423 / 423 通过**（118 文件 0 向上/0 SCC；含实测多协议路由器、`steer` 跨协议切换、`conversation_spawn`、装饰器保真与共享 `wireModelId` 校验） | `npm run test:package`：PASS（`0.14.0`, 253 entries, 8 prompts） |
| Python | `.venv/bin/python -m pytest -q tests`：**286 passed, 249 subtests passed**（`-W error` 下 v0.14.0 6 项 0 warnings；112 模块 0 向上/0 SCC，`dependencies = []`） | `.venv/bin/python scripts/check-package.py`：OK（`solaris_agent-0.14.0-py3-none-any.whl`, 131 entries, 8 prompts；`uv lock --check` 通过） |
| Rust | `RUSTFLAGS="-D warnings" cargo test --locked --all-targets --all-features`：**331 passed, 0 failed（0 warnings）**；`--all-targets`：**329 passed, 0 failed（0 warnings）**（`rust/src/llm/` `0` `unsafe`，`0` 新增 crate，0 向上/0 SCC） | `python3 scripts/check-package.py`：OK（`solaris-agent-0.14.0.crate`, 192 entries, 8 prompts，**`default + preserve_order` 双模式源码外消费通过**；已清理 `rust/target`） |

### v0.13.0 本地发布基线（2026-12-03）

| 项目 | 记录 |
|---|---|
| 整体与语言包版本 | 整体、TypeScript、Python、Rust 均为 `0.13.0`（沿用 `SESSION_SCHEMA_VERSION = 6` 与既有派生 `INDEX_VERSION`［TS `4` / Python `7` / Rust `7`］，核心零新增第三方依赖） |
| 升版的 4 项共同 schema | `conversation-runtime@0.7.0`、`async-execution-engine@0.5.0`、`model-catalog@0.5.0`、`session-service@0.13.0` |
| 维持原版的 8 项共同 schema | `sideband-and-collaboration@0.2.0`、`context-compaction@0.2.0`、`human-interaction@0.1.0`、`session-configuration@0.7.0`、`tool-conversations@0.11.0`、`timeline-branches@0.5.0`、`usage-statistics@0.3.0`、`conversation-delegation@0.8.0` |
| 规格与代码独立审查 | 根规格经独立 `software-architect` 多轮对抗审查（Pillars 1–4 清除 5 P0 / 7 P1 / 5 P2，Pillar 5 清除 3 P0 / 4 P1 / 3 P2，全部 `APPROVED: 0 P0 / 0 P1 / 0 P2`）；三语言实现各经独立架构师深度对抗审查及跨语言边界排雷（含 TS Node 24 实测修复 `CONNECT` `http.request`/IP 证书 `host`/IP `https://` 代理 `servername: ''`、Python `record_attempt_terminal`/`_commit_req_pending` 抢占与 `asyncio.timeout`、Rust `/error/code: null` 回退、规范化前代理校验与 `dispatch`/`settle` 5 处 `timeout(null)` 收口、三语言 `no_proxy` `Domain` 排除 IPv4 齐平）全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，三语言 6 层 DAG 均保持 `0` 向上依赖、`0` SCC，Rust `llm/` 零 `unsafe` |
| 交付状态 | 附注 tag `v0.13.0`（归档 [2026-12-03-v0-13-0-model-retry-and-transport-diagnostics](../openspec/changes/archive/2026-12-03-v0-13-0-model-retry-and-transport-diagnostics/proposal.md)）；私有 registry 上传待执行 |

| 语言验证 | 单元测试 / 集成测试 | 源码外分发产物消费验证 |
|---|---|---|
| TypeScript（Node >= 24） | `npm run check` + `npm test`：**418 / 418 通过**（118 文件 0 向上/0 SCC；含实测 HTTP/HTTPS `CONNECT` 与 TLS-in-TLS 代理、子进程零 `stderr`、退避重试与协议齐平校验） | `npm run test:package`：PASS（`0.13.0`, 253 entries, 8 prompts） |
| Python | `.venv/bin/python -m pytest -q tests`：**280 passed, 249 subtests passed**（`-W error` 下 v0.13.0 22 项 0 warnings；112 模块 0 向上/0 SCC，`dependencies = []`） | `.venv/bin/python scripts/check-package.py`：OK（`solaris_agent-0.13.0-py3-none-any.whl`, 131 entries, 8 prompts；`uv lock --check` 通过） |
| Rust | `RUSTFLAGS="-D warnings" cargo test --locked --all-targets --all-features`：**323 passed, 0 failed（0 warnings）**；`--all-targets`：**321 passed, 0 failed（0 warnings）**（`rust/src/llm/` `0` `unsafe`，`0` 新增 crate，0 向上/0 SCC） | `python3 scripts/check-package.py`：OK（`solaris-agent-0.13.0.crate`, 191 entries, 8 prompts，**`default + preserve_order` 双模式源码外消费通过**；已清理 `rust/target`） |

### v0.12.0 本地发布基线（2026-12-03）

| 项目 | 记录 |
|---|---|
| 整体与语言包版本 | 整体、TypeScript、Python、Rust 均为 `0.12.0`（沿用 `SESSION_SCHEMA_VERSION = 6` 与既有派生 `INDEX_VERSION`［TS `4` / Python `7` / Rust `7`］，核心零新增第三方依赖） |
| 升版的 3 项共同 schema | `async-execution-engine@0.4.0`、`session-service@0.12.0`、`tool-conversations@0.11.0` |
| 维持原版的 9 项共同 schema | `conversation-runtime@0.6.0`、`sideband-and-collaboration@0.2.0`、`context-compaction@0.2.0`、`human-interaction@0.1.0`、`session-configuration@0.7.0`、`timeline-branches@0.5.0`、`model-catalog@0.4.0`、`usage-statistics@0.3.0`、`conversation-delegation@0.8.0` |
| 规格与代码独立审查 | 根规格经独立 `software-architect` 2 轮对抗审查清零全部 2 P0 / 5 P1 / 3 P2（`APPROVED: 0 P0 / 0 P1 / 0 P2`）；三语言实现各经 2 轮独立架构师代码审查及跨语言边界交叉验证（统一修补 `paused` 态预检隔离、排空清理竞态驱动内存队列、外置桩严格 `bytes > 65,536` 校验与 8 级 CAS 确定性决胜序）全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，三语言 6 层 DAG 均保持 `0` 向上依赖、`0` SCC |
| 交付状态 | 附注 tag `v0.12.0`（归档 [2026-12-03-v0-12-0-observation-watch-and-followup-semantics](../openspec/changes/archive/2026-12-03-v0-12-0-observation-watch-and-followup-semantics/proposal.md)）；私有 registry 上传待执行 |

| 语言验证 | 单元测试 / 集成测试 | 源码外分发产物消费验证 |
|---|---|---|
| TypeScript（Node >= 24） | `npm run check` + `npm test`：**402 / 402 通过**（115 文件 0 向上/0 SCC） | `npm run test:package`：PASS（`0.12.0`, 247 entries, 8 prompts） |
| Python | `.venv/bin/python -m pytest -q tests`：**258 passed, 249 subtests passed**（109 模块 0 向上/0 SCC，`dependencies = []`） | `.venv/bin/python scripts/check-package.py`：OK（`solaris_agent-0.12.0-py3-none-any.whl`, 130 entries, 8 prompts；`uv lock --check` 通过） |
| Rust | `RUSTFLAGS="-D warnings" cargo test --locked --all-targets --all-features`：**304 passed, 0 failed（0 warnings）**；`--all-targets`：**302 passed, 0 failed（0 warnings）**（含全部 46 个公开 `async fn` 编译期 `Send` 校验，0 新增 crate，0 向上/0 SCC） | `python3 scripts/check-package.py`：OK（`solaris-agent-0.12.0.crate`, 189 entries, 8 prompts，**`default + preserve_order` 双模式源码外消费通过**；已清理 `rust/target`） |

### v0.11.1 本地发布基线（2026-12-02，补丁修复）

| 项目 | 记录 |
|---|---|
| 整体与语言包版本 | 整体、TypeScript、Python、Rust 均为 `0.11.1`（沿用 `SESSION_SCHEMA_VERSION = 6`，核心零新增第三方依赖） |
| 共同 Schema 变化 | 无（全部 12 项共同 Schema 维持 `0.11.0` 版本） |
| 修复范围 | 1) 三语言 `reasoning` 块可选 `reasoningFormat`/`reasoningSummary`（严格非空校验）与 `openai-responses` `reasoning_text` 通道无损多步回放（零回归官方 OpenAI `summary_text` + `encrypted_content` 路径）；2) `openai-responses` 线层剥离尾部 Layer 7 通知与投影全部 6 类非 Layer 7 `synthetic: true` 工具对为结构化 `role: "user"` 项（保留多模态 `input_image`，持久化日志原样不变）；3) 补齐 Carbon 审视识别的 D1–D8/D10 三语言协议齐平项与入站 SSE 空 `delta` / 无 `output_index` 单调槽位防碰撞 / 交错纯加密块保序 |
| 独立代码审查 | 三语言实现各经 2–3 轮独立 `software-architect` 对抗审查与跨语言边界交叉验证全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，三语言 6 层 DAG 均保持 `0` 向上依赖、`0` SCC |
| 交付状态 | 附注 tag `v0.11.1`；私有 registry 上传待执行 |

| 语言验证 | 单元测试 / 集成测试 | 源码外分发产物消费验证 |
|---|---|---|
| TypeScript（Node >= 24） | `npm run check` + `npm test`：**392 / 392 通过**（115 文件 0 向上/0 SCC） | `npm run test:package`：PASS（`0.11.1`, 247 entries, 8 prompts） |
| Python | `.venv/bin/python -m pytest -q tests`：**244 passed, 249 subtests passed**（111 模块 0 向上/0 SCC，`dependencies = []`） | `.venv/bin/python scripts/check-package.py`：OK（`solaris_agent-0.11.1-py3-none-any.whl`, 130 entries, 8 prompts） |
| Rust | `RUSTFLAGS="-D warnings" cargo test --locked --all-targets --all-features`：**291 passed, 0 failed（0 warnings）**；`--all-targets`：**289 passed, 0 failed（0 warnings）**（0 新增 crate；0 向上/0 SCC） | `python3 scripts/check-package.py`：OK（`solaris-agent-0.11.1.crate`, 188 entries, 8 prompts，**`default + preserve_order` 双模式源码外消费通过**；已清理 `rust/target`） |

### v0.11.0 本地发布基线（2026-12-02）

| 项目 | 记录 |
|---|---|
| 整体与语言包版本 | 整体、TypeScript、Python、Rust 均为 `0.11.0`（沿用 `SESSION_SCHEMA_VERSION = 6`，派生 `INDEX_VERSION` 升至 TS `4` / Python `7` / Rust `7`，核心零新增第三方依赖） |
| 升版的 6 项共同 schema | `session-configuration@0.7.0`、`session-service@0.11.0`、`tool-conversations@0.10.0`、`timeline-branches@0.5.0`、`conversation-runtime@0.6.0`、`conversation-delegation@0.8.0` |
| 维持原版的 6 项共同 schema | `async-execution-engine@0.3.0`、`sideband-and-collaboration@0.2.0`、`context-compaction@0.2.0`、`human-interaction@0.1.0`、`model-catalog@0.4.0`、`usage-statistics@0.3.0` |
| 规格与代码独立审查 | 根规格经独立 `software-architect` 3 轮对抗审查全部清零（`APPROVED: 0 P0 / 0 P1 / 0 P2`）；三语言实现各经 2–3 轮独立架构师代码审查及跨语言边界交叉验证（含重入快速失败 `409 reentrant-surface-update`、零撕裂读原子同步提交、`root/SKILL.md` 与 `references/SKILL.md` 监控指纹、有界资源 BFS/DFS、`close()` 与在途 `sink.applySkills()` 竞态、时间线区间会计请求可见性）全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，三语言 6 层 DAG 均保持 `0` 向上依赖、`0` SCC |
| 交付状态 | 附注 tag `v0.11.0`（归档 [2026-12-02-v0-11-0-live-skill-loader-metadata-and-trajectory-reads](../openspec/changes/archive/2026-12-02-v0-11-0-live-skill-loader-metadata-and-trajectory-reads/proposal.md)）；私有 registry 上传待执行 |

| 语言验证 | 单元测试 / 集成测试 | 源码外分发产物消费验证 |
|---|---|---|
| TypeScript（Node >= 24） | `npm run check` + `npm test`：**386 / 386 通过**（115 文件 0 向上/0 SCC） | `npm run test:package`：PASS（`0.11.0`, 247 entries, 8 prompts） |
| Python | `.venv/bin/python -m pytest -q tests`：**235 passed, 249 subtests passed**（111 模块 0 向上/0 SCC，`dependencies = []`） | `.venv/bin/python scripts/check-package.py`：OK（`solaris_agent-0.11.0-py3-none-any.whl`, 130 entries, 8 prompts） |
| Rust | `RUSTFLAGS="-D warnings" cargo test --locked --all-targets --all-features`：**276 passed, 0 failed（0 warnings）**；`--all-targets`：**274 passed, 0 failed（0 warnings）**（0 新增 crate；0 向上/0 SCC） | `python3 scripts/check-package.py`：OK（`solaris-agent-0.11.0.crate`, 187 entries, 8 prompts，**`default + preserve_order` 双模式源码外消费通过**；已清理 `rust/target`） |

### v0.10.1 本地发布基线（2026-12-01，补丁修复）

| 项目 | 记录 |
|---|---|
| 整体与语言包版本 | 整体、TypeScript、Python、Rust 均为 `0.10.1`（沿用 `SESSION_SCHEMA_VERSION = 6`，核心零新增第三方依赖） |
| 共同 Schema 变化 | 无（全部 12 项共同 Schema 维持 `0.10.0` 版本） |
| 修复范围 | Rust 新增 L0 `util/json.rs`（`canonical_json_bytes`/`canonical_json_string`），全 crate 统一替代依赖有序 `BTreeMap` 的规范 JSON 序列化，彻底免疫下游 Cargo `serde_json/preserve_order` 特性统一；验证 TypeScript 与 Python 已递归按键排序不受影响 |
| 交付状态 | 附注 tag `v0.10.1`；私有 registry 上传待执行 |

| 语言验证 | 单元测试 / 集成测试 | 源码外分发产物消费验证 |
|---|---|---|
| TypeScript（Node >= 24） | `npm run check` + `npm test`：378 / 378 通过 | `npm run test:package`：PASS（`0.10.1`, 243 entries, 8 prompts） |
| Python | `.venv/bin/python -m pytest -q tests`：225 passed, 249 subtests passed | `.venv/bin/python scripts/check-package.py`：OK（`solaris_agent-0.10.1-py3-none-any.whl`, 129 entries, 8 prompts） |
| Rust | `cargo test --locked --all-targets --all-features`：268 passed, 0 failed（0 warnings）；`--all-targets`：266 passed（0 warnings）；**统一启用 `serde_json/preserve_order` 临时 workspace 全量通过 266/266** | `python3 scripts/check-package.py`：OK（`solaris-agent-0.10.1.crate`, 185 entries, 8 prompts，**`default + preserve_order` 双模式源码外消费通过**；已清理 `rust/target`） |

### v0.10.0 本地发布基线（2026-12-01）

| 项目 | 记录 |
|---|---|
| 整体与语言包版本 | 整体、TypeScript、Python、Rust 均为 `0.10.0`（沿用 `SESSION_SCHEMA_VERSION = 6`，核心零新增第三方依赖） |
| 升版的 3 项共同 schema | `session-service@0.10.0`、`tool-conversations@0.9.0`、`timeline-branches@0.4.0` |
| 维持原版的 9 项共同 schema | `conversation-runtime@0.5.0`、`async-execution-engine@0.3.0`、`sideband-and-collaboration@0.2.0`、`context-compaction@0.2.0`、`human-interaction@0.1.0`、`session-configuration@0.6.0`、`model-catalog@0.4.0`、`usage-statistics@0.3.0`、`conversation-delegation@0.7.0` |
| 规格与代码独立审查 | 根规格经独立 `software-architect` 2 轮对抗审查并修补全部 5 P0 / 8 P1 / 4 P2；三语言实现各经 2–3 轮独立架构师代码审查及跨语言边界交叉验证（含 `DigestDrift` 尾回放/自愈、`manifest.frontier.seq` 篡改回退、开放态删除免刷盘、异步取消门控原子性）全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，三语言 6 层 DAG 均保持 `0` 向上依赖、`0` SCC |
| 交付状态 | 附注 tag `v0.10.0`（归档 [2026-12-01-v0-10-0-lazy-session-open-and-indexed-reads](../openspec/changes/archive/2026-12-01-v0-10-0-lazy-session-open-and-indexed-reads/proposal.md)）；私有 registry 上传待执行 |

| 语言验证 | 单元测试 / 集成测试 | 源码外分发产物消费验证 |
|---|---|---|
| TypeScript（Node >= 24） | `npm run check` + `npm test`：378 / 378 通过（113 文件 0 向上/0 SCC） | `npm run test:package`：PASS（`0.10.0`, 243 entries, 8 prompts） |
| Python | `.venv/bin/python -m pytest -q tests`：225 passed, 249 subtests passed（110 模块 0 向上/0 SCC，`dependencies = []`） | `.venv/bin/python scripts/check-package.py`：OK（`solaris_agent-0.10.0-py3-none-any.whl`, 129 entries, 8 prompts） |
| Rust | `cargo test --locked --all-targets --all-features`：266 passed, 0 failed（0 warnings）；`--all-targets`：264 passed, 0 failed（0 warnings；0 新增 crate；0 向上/0 SCC） | `python3 scripts/check-package.py`：OK（`solaris-agent-0.10.0.crate`, 184 entries, 8 prompts，全量 v0.10.0 公开 API 覆盖；已清理 `rust/target`） |

### v0.9.0 本地发布基线（2026-12-01）

| 项目 | 记录 |
|---|---|
| 整体与语言包版本 | 整体、TypeScript、Python、Rust 均为 `0.9.0`（核心零新增第三方依赖） |
| 升版的 5 项共同 schema | `session-configuration@0.6.0`、`conversation-runtime@0.5.0`、`conversation-delegation@0.7.0`、`tool-conversations@0.8.0`、`session-service@0.9.0` |
| 维持原版的 7 项共同 schema | `async-execution-engine@0.3.0`、`sideband-and-collaboration@0.2.0`、`context-compaction@0.2.0`、`human-interaction@0.1.0`、`timeline-branches@0.3.0`、`model-catalog@0.4.0`、`usage-statistics@0.3.0` |
| 规格与代码独立审查 | 根规格经独立 `software-architect` 2 轮对抗审查并修补全部 5 P0 / 6 P1 / 4 P2 / R2-P1；三语言功能实现与全仓 pre-v0.4–v0.8 遗留清理（TS `-1,115L`、Python `-1,033L`、Rust `-2,537L`）各经 2–3 轮独立架构师代码审查全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，三语言 6 层 DAG 均保持 `0` 向上依赖、`0` SCC |
| 交付状态 | 附注 tag `v0.9.0`（归档 [2026-12-01-v0-9-0-agent-skills-and-spawn-resolution](../openspec/changes/archive/2026-12-01-v0-9-0-agent-skills-and-spawn-resolution/proposal.md)）；私有 registry 上传待执行 |

| 语言验证 | 单元测试 / 集成测试 | 源码外分发产物消费验证 |
|---|---|---|
| TypeScript（Node >= 24） | `npm run check` + `npm test`：360 / 360 通过（108 文件 0 向上/0 SCC） | `npm run test:package`：PASS（`0.9.0`, 233 entries, 8 prompts） |
| Python | `.venv/bin/python -m pytest -q tests`：205 passed, 249 subtests passed（105 文件 0 向上/0 SCC，`dependencies = []`） | `.venv/bin/python scripts/check-package.py`：OK（`solaris_agent-0.9.0-py3-none-any.whl`, 124 entries, 8 prompts） |
| Rust | `cargo test --locked --all-targets --all-features`：255 passed, 0 failed（0 warnings）；`--all-targets`：253 passed, 0 failed（0 warnings；0 新增 crate；0 向上/0 SCC） | `python3 scripts/check-package.py`：OK（`solaris-agent-0.9.0.crate`, 181 entries, 8 prompts；已清理 `rust/target`） |

### v0.8.0 本地发布基线（2026-11-30）

| 项目 | 记录 |
|---|---|
| 整体与语言包版本 | 整体、TypeScript、Python、Rust 均为 `0.8.0` |
| 升版的 6 项共同 schema | `conversation-runtime@0.4.0`、`session-configuration@0.5.0`、`tool-conversations@0.7.0`、`conversation-delegation@0.6.0`、`sideband-and-collaboration@0.2.0`、`session-service@0.8.0` |
| 维持原版的 6 项共同 schema | `async-execution-engine@0.3.0`、`context-compaction@0.2.0`、`human-interaction@0.1.0`、`timeline-branches@0.3.0`、`model-catalog@0.4.0`、`usage-statistics@0.3.0` |
| 规格与代码独立审查 | 设计规格经 Claude Opus 5.5 与 Gemini 4 Carbon 独立双审 2 轮 `APPROVED (0 P0 / 0 P1)`；三语言功能实现各经独立审查 2 轮 `APPROVED (0 P0 / 0 P1 / 0 P2)`；随后完成三语言贴合各自惯例的严格无环 6 层内部目录重分层（0 向上跨层依赖、0 顶层/子模块 SCC 环路），三路二次独立架构复审全部 **`APPROVED (0 P0 / 0 P1 / 0 P2)`** |
| 示例消费产物校验 | `examples/macro-observatory/vendor/solaris-agent-0.8.0.tgz`（229 files，SHA-256 `0faca20e0d7616aa3fd58921329969a186eb22bec11b4867db8dee79cc108912`），已随 v0.8.0 优化（`toolPool.mode: 'locked'`、`compaction.toolsMode: 'disabled'`、旧 v4 会话优雅跳过、`status()` 工具观测），`npm run check && npm test && npm run test:package` 129 passed / 1 skipped / 0 failed |
| 交付状态 | 附注 tag `v0.8.0`（归档 [v0-8-0-dynamic-host-surface-and-tool-pool](../openspec/changes/archive/2026-11-30-v0-8-0-dynamic-host-surface-and-tool-pool/proposal.md)）；私有 registry 上传待执行 |

| 语言验证 | 单元测试 / 集成测试 | 源码外分发产物消费验证 |
|---|---|---|
| TypeScript（Node >= 24） | `npm run check` + `npm test`：351 / 351 通过（含 16 项 v0.8.0 对抗测试）；`probe-scheduling-benchmark --self-test` 通过 | `npm run test:package`：PASS（`0.8.0`, 229 entries, 8 prompts） |
| Python | `.venv/bin/python -m pytest -q tests`：208 passed, 380 subtests passed（含 18 项 v0.8.0 对抗测试） | `.venv/bin/python scripts/check-package.py`：OK（`solaris_agent-0.8.0-py3-none-any.whl`, 122 entries, 8 prompts） |
| Rust | `cargo test --offline --locked --all-features`：264 passed, 0 failed（190 unit + 74 integration，含 11 项 v0.8.0 对抗测试）；`--lib`：188 passed；`http_server` 示例编译通过 | `python3 scripts/check-package.py`：OK（`solaris-agent-0.8.0.crate`, 180 entries, 8 prompts；已清理 `rust/target`） |

### v0.3.0 发布记录（2026-11-22）

| 项目 | 记录 |
|---|---|
| 整体与语言包版本 | 整体、TypeScript、Python、Rust 均为 `0.3.0` |
| 共同 schema 升至 `0.3.0` | `tool-conversations`、`session-configuration`、`interactive-channel`、`session-service` |
| 共同 schema 升至 `0.2.0` | `timeline-branches`、`usage-statistics`、`conversation-delegation` |
| 发布范围 | 七项共同 change 已归档并合入主规格，完整版本映射及升级动作见[根 README](../README.zh-CN.md#版本与兼容性) 和 [CHANGELOG](../CHANGELOG.md) |
| 交付状态 | 本地源码版本基线。附注 tag、正式分发产物与 registry 上传待执行 |

本次发布一致性检查通过，覆盖三份包清单、三份锁文件及 11 项共同 schema。根主规格严格校验 12/12 通过，三份原生实现主规格也各自通过严格校验。

| 快速回归 | 结果 |
|---|---|
| TypeScript，Node.js `26.13.1` | 2,945 项通过，2 项可选 stdio 用例跳过 |
| Python | 全量重跑 2,112 项及 1,894 个子测试通过。首轮一项 20 毫秒期限用例失败，该用例单独复核通过 |
| Rust，默认特性 | 142 个测试目标全部通过，共 1,735 项通过，0 项忽略 |

### v0.2.0 发布记录（2026-11-19）

| 项目 | 值 |
|---|---|
| 整体版本 | `0.2.0` |
| TypeScript 包 | `0.2.0` |
| Python 包 | `0.2.0` |
| Rust crate | `0.2.0` |
| 共同 Schema | `workflow-channel`、`session-configuration` 为 `0.2.0`；其余 9 项（`session-service`、`generation-channel`、`interactive-channel`、`loop-channel`、`tool-conversations`、`timeline-branches`、`model-catalog`、`usage-statistics`、`conversation-delegation`）为 `0.1.0` |
| 许可证 | Proprietary / All rights reserved |
| 发布提交 | `ffc4342`（`chore(release): publish 0.2.0`） |
| Git Tag | `v0.2.0`（附注 tag，指向 `ffc4342`，本地已创建，待推送） |
| 发布状态 | 源码基线已冻结，干净工作区构建产物已核验；私有 registry 上传待执行 |

从提交 `ffc4342` 在干净工作树构建的产物摘要：

| 产物文件名 | 大小（bytes） | SHA-256 |
|---|---:|---|
| `solaris-agent-0.2.0.tgz` | 532,847 | `2935fefb0657b9e302274fe158b8a8bc9b9c60dfc0264d252e4bda405a9d359e` |
| `solaris_agent-0.2.0-py3-none-any.whl` | 395,500 | `c6a50739f3c7fc7c7bc5a48a8163e0936030bd4c6a34d4cd7c6833ac0d555469` |
| `solaris_agent-0.2.0.tar.gz` | 1,045,490 | `a1a12328a3188893d6dca9bf01fce7a800dfbde9b300bf24469a65fc6e47829e` |
| `solaris-agent-0.2.0.crate` | 1,569,722 | `2105bbe196f944310f2fc7261fe453fe4fe04564d086d29545d7b7ce0fd7e93e` |

`v0.2.0` 验证摘要：

- `scripts/check-release.py --tag v0.2.0` 通过；四目录 `openspec validate --all --strict --no-interactive`（根 12、TypeScript 5、Python 4、Rust 3）全部通过。
- TypeScript 2678 项测试通过，`tsc --noEmit` 通过；tarball（243 条目）源码外 ESM 与严格类型消费通过。
- Python 1694 项测试（1822 subtests）通过；wheel（135 条目）源码外默认模式与 `[mcp]` 模式消费通过。
- Rust 默认与 `--all-features` 测试全部通过；`.crate`（302 文件）源码外独立 consumer 编译与运行通过。

### v0.1.0 发布记录（2026-11-17，历史基线）

| 项目 | 值 |
|---|---|
| 整体版本 | `0.1.0` |
| TypeScript 包 | `0.1.0` |
| Python 包 | `0.1.0` |
| Rust crate | `0.1.0` |
| 共同 Schema | 全部 11 项共同 schema 均为 `0.1.0` |
| 许可证 | Proprietary / All rights reserved |
| 发布提交 | `4a8f68f`（`chore(release): freeze 0.1.0 as the first published baseline`） |
| Git Tag | `v0.1.0`（附注 tag，指向 `4a8f68f`，本地已创建，待推送） |
| 发布状态 | 源码基线已冻结，干净工作区构建产物已核验；私有 registry 上传待执行 |

从提交 `4a8f68f` 在干净工作树构建的产物摘要：

| 产物文件名 | 大小（bytes） | SHA-256 |
|---|---:|---|
| `solaris-agent-0.1.0.tgz` | 531,796 | `0fbd1b13d30ce5cbf703f7455d27c8cd5ce71d079705df776b1cf4cf3e27dc19` |
| `solaris_agent-0.1.0-py3-none-any.whl` | 394,831 | `2a5c335df798d84c93a4360bd1e380d7766a9f0e04e766a2b8a6ba6d2f79252c` |
| `solaris_agent-0.1.0.tar.gz` | 1,039,144 | `7b20fe0b17a157762df10d75590f1e8d08969662ff034dee0e07c19ae05a0ba4` |
| `solaris-agent-0.1.0.crate` | 1,561,747 | `56412f0ac1ed6211da2b934482cfe5cdc9f5dbf54fe888a1d7b172a268054c33` |

注：Python wheel/sdist 内嵌构建时间戳，Rust `.crate` 内嵌 `.cargo_vcs_info.json` 的 git commit SHA-1，因此不同提交或不同时间重建时归档字节数和哈希会变化；发布基线身份以 git tag 与对应提交为准。

## 私有 Registry 上传与回滚约定

向外部私有 registry 发布需要目标仓库地址、凭据与书面授权：

1. 推送已核验的附注 tag：`git push origin v0.2.0`。
2. 上传构建产物至私有 registry：
   - TypeScript：配置私有 `publishConfig.registry` 后执行 `npm publish`。
   - Python：`twine upload --repository-url <private-index> dist/sdk/*.whl dist/sdk/*.tar.gz`。
   - Rust：`cargo publish --registry <private-registry>`。
3. 在隔离环境从私有 registry 安装三语言包并复跑消费验证，将下载产物摘要补充至本页发布记录。

若发布后发现缺陷，不得删除或移动已推送的 tag，也不得覆盖同版本号产物。应先在私有 registry 执行 yank 或下架以阻止新增安装，再按版本递增规则发布新的 patch 或 minor 版本修复。
