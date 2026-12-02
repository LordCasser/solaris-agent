# Solaris Agent for TypeScript

`solaris-agent`（TypeScript，`0.11.1`）是 Solaris Agent 的 Node.js 原生进程内统一 Conversation 运行时 SDK。宿主应用通过包根入口声明模型服务商（`providers`）、静态核心工具与 MCP 工具（`registeredTools`/`mcpSources`，归属保留组 `'default'`）、可选动态工具组（`toolGroups`）、纯内存实时 Agent Skills（`skills` 或内置零新增依赖监听重载的 `createSkillLoader(options)`，兼容 `agentskills.io` 解析与发现工具 `parseSkillMarkdown`/`parseSkillDir`/`discoverSkills`）以及声明式对话画像（`defineProfile`，含中性 `toolPool`、纯语法声明式 `knowledge` 选择器与 `delegation.inheritSkills`）；支持单一原子热更新 `server.updateSurface(patch)`（绑定 `SkillLoader` 时实施单写者守卫 `409 skill-loader-managed`）、三层会话覆盖栈（`session.setOverrides` / `overrides`）、会话级原子元信息合并更新 `session.updateMetadata(patch, { touchUpdatedAt? })`、统一子对话派生解析 `resolveSpawn`、O(working_set) 惰性前缀冷开（索引 v4）与非阻塞异步 `openSession`/`forkSession`/`deleteSession`、完整只读轨迹 API（`branches`/`turns`/`messagesPage`/`messageSummaries`/`toolFacts`/`toolFactsByRefs`/防符号链接整文件验签 `readArtifact`）、逐项容错枚举 `server.listSessionSummaries()`、100% 无锁钉死快照检视 `server.inspectSession(sessionId)`（`SessionInspector`）以及只读枚举（`server.listTools` / `server.listSkills` / `session.listTools`）。SDK 在可配置单数据卷或按会话粒度独占锁（`node:sqlite`，`storage.lockScope: 'volume' | 'session'`）保护下管理多对话注册表（`ConversationRegistry`）、11 相位 ReActLoop、单一自动重叠五车道 `ToolScheduler`、正交 `Directive` 事务、Turn-Start 锁定快照下的保 KV Cache 渐进披露与终态分页 `read_artifact`、可配置 `toolsMode` 的非侵入式 `conversation.sideband` 与成对合成跨对话协作、闭合单元选择性压缩（`CompactionView + RawTail`）、15 类事件有界 `watch`（含 `skills_changed`）以及传输无关的持久化 HITL 待回复通道（`session.interactions`）。

SDK 内核彻底剥离了业务 IAM 鉴权（无 `Principal`/`Authorizer`/`Submitter`/`sources`）和四通道枚举（`generation`/`workflow`/`interactive`/`loop`），将控制面收口到 `Session`、`ConversationHandle` 与 `InteractionChannel`。对外 HTTP 路由、SSE 帧传输、身份认证与进程监听由宿主应用负责；参考交付层见 [examples/http-server.ts](examples/http-server.ts)。跨语言共同行为规格与五层演进提案见根 [OpenSpec](../openspec/README.md)，TypeScript 实现约束与五层变更记录见 [typescript/openspec/](openspec/README.md)。

## 运行环境与快速验证

本包采用原生 ESM 构建，`package.json` 的 `engines` 要求 **Node.js >= 24.0.0**（[src/storage/lock.ts](src/storage/lock.ts) 依赖 Node 24 内置 `node:sqlite` 实现跨进程数据卷独占锁）。若本机默认 `PATH` 指向旧版 Node，命令前需显式注入 Node 24+ 路径：

```sh
cd typescript
PATH=/opt/homebrew/bin:$PATH npm ci
PATH=/opt/homebrew/bin:$PATH npm run check
PATH=/opt/homebrew/bin:$PATH npm test
PATH=/opt/homebrew/bin:$PATH npm run test:package
```

- `npm run build`：执行 `tsc -p tsconfig.json` 编译至 `dist/`，并将 `src/runtime/prompts/` 下的 8 份提示词 Markdown 资产复制到 `dist/src/runtime/prompts/`。
- `npm run check`：执行 `tsc --noEmit` 严格类型检查。
- `npm test`：先执行构建，再通过 `node --test dist/test/*.test.js` 运行全量测试套件（含真实子进程 `SIGKILL` 崩溃恢复验证）。
- `npm run test:package`：运行 [scripts/check-package.mjs](scripts/check-package.mjs)，在源码目录之外的临时工程中安装 `npm pack` 生成的实际 `.tgz` 产物，端到端验证 8 份提示词资产、Layers 1–5 ESM 运行时消费与严格 TypeScript 类型消费。

> **`0.11.1` 补丁说明**：保持 `SESSION_SCHEMA_VERSION = 6` 与全部既有会话完全兼容；为 `ContentBlock(type: 'reasoning')`、`storage/response.ts` 与 `llm/attempt.ts` 白名单新增可选字段 `reasoningFormat?: 'content' | 'summary'` 与 `reasoningSummary?: string` 并在 L4 `providerRequest` / L2 适配器跨模型切换时同步剥离；升级 `openai-responses`（`src/llm/openaiResponses.ts`）以无损往返 DeepSeek 风格 `reasoning_text`（`content`）与官方 `summary_text` + `encrypted_content`、支持 `response.completed`/`response.incomplete` 回退提取、规范 `include: ['reasoning.encrypted_content']` 与 `effort: 'none'`、将尾部 Layer 7 通知及剩余 `synthetic: true` 工具对仅在出站层投影为结构化 `user` 项（不改持久日志），并在 `tools` 为空时省略 `tool_choice` 及在 `toolChoice: 'none'` 拒绝 `function_call`。
>
> **从 `0.10.x` 升级至 `0.11.0` 须知**：`0.11.0` 维持 `SESSION_SCHEMA_VERSION = 6` 与既有会话日志完全兼容，同时彻底移除磁盘 `.skill-blobs/` 与每会话 `skills.json`（及 `UpdateSurfacePatch.refreshOpenSessionSkills`、`UpdateSurfaceResult.{skillsRefreshed,skillRefreshFailures}` 与 `409 skill-in-use`），改为纯内存 `HostSurfaceSnapshot.skills` 与实时可监听 `createSkillLoader(options)`（打开既有 v6 会话时静默忽略遗留 `skills.json`，`deleteSession` 尽力清理）；派生读索引自动升级为 `INDEX_VERSION = 4`（旧 v3 索引打开时自动失效重算，补齐独立 `CallMeta.preparedArtifactRef`、`RequestMeta.resultBodyArtifactRef` 并修复内联 `<= 8 KiB` 图片 `sha256` 误索引）；新增 `Session.updateMetadata(patch, { touchUpdatedAt? })`（同时 `rewind` 保留实时 `metadata`/`updatedAt`/`maxSessionTokens`、`forkSession({ metadata })` 仅覆写 `session:meta.metadata` 不改写 `conversation:<root>.metadata`、`Session.view()` 暴露 `metadata` 与 `updatedAt`）、第 15 类 `WatchEvent` `skills_changed` 以及 `Session` / `SessionInspector` 完整只读轨迹 API（`branches()`、`turns(opts?)`［省略 `conversationId` 统一取目标分支前台对话］、`toolFacts(opts?)` 与防符号链接整文件验签 `readArtifact(ref, opts?)`）。
>
> **从 `0.8.0` 升级至 `0.9.0+` 须知**：`0.9.0` 将持久会话格式升级为 `SESSION_SCHEMA_VERSION = 6`（规范化 `ActiveBinding` 为 `loadedSkills` 与 `instructionPreset`，实现指纹 descriptor 升至纯结构 `version = 6` 并在 `M1 <-> M2`、`spawn` 与 `rewind` 时原子对账 `BINDING_KEY`）；彻底移除 `resolveSpawnMetadata`（传入报 `400 invalid-server-config`，统一由 `resolveSpawn` 取代）与 `Profile.knowledge.{skillsDirectory,onDemandSkills,discoverableSkills}`（报 `400 invalid-profile`）。尝试读取 `schemaVersion !== 6` 的旧日志时，会严格早于任何 `conversation:*` 解析以 `409 session-schema-unsupported`（`{ found, supported: 6 }`）明确拒绝。
>
> **从 `0.6.0` 升级至 `0.7.0+` 须知**：`0.7.0` 起将默认锁文件名由 `.solaris-agent.lock` 切换为中性 `.lock`，默认存储布局由扁平 `'flat'` 切换为内聚 `'per-session-dir'`。升级前必须先停止全部 `0.6.0` 进程（两版本锁名不同不可混跑）；若启动时检测到旧版 `*.jsonl` 扁平会话文件，默认 `'per-session-dir'` 模式会以 `409 storage-layout-mismatch` 拒绝启动以防静默孤立旧历史——如需原地沿用旧数据卷，请显式传入 `storage: { layout: 'flat', lockFile: '.solaris-agent.lock' }`。此外，锁文件属 SDK 内部资源，同一进程内的宿主代码切勿直接打开或关闭锁文件（POSIX `fcntl` 锁按进程生效）。

## 五层统一架构概览

1. **Layer 1 — 统一 Conversation 核心、不可变版本化 HostSurface、实时内存 SkillLoader 与中性 ToolPool**：以 `defineProfile` 声明完成策略（`open | strict | collaborative`，统一支持 `CompletionGate` 结算裁决器 `onBeforeSettle`、命名预设 `settlePresets` 与 `maxSettleBounces`）、可选对话级任务黑板 `taskBoard`（默认 `'tree'` 拓扑可见性与第 7 层保 KV Cache 增量提醒）、驻留语义（`persistent | ephemeral`）、中性 `toolPool`（默认 `'locked'` 或按组模式 `'dynamic'`，含 `dynamicDelivery` 与 `discovery: 'auto' | 'always'`）、纯语法声明式 `knowledge` 选择器（直读服务端内存 `HostSurfaceSnapshot.skills`，支持 `createSkillLoader(options)` 统一多根发现、`transform`、`staticSkills`、单飞合并 `reload()` 与零依赖去抖 `lstat` 监听，零 `.skill-blobs/` 与零 `skills.json`）、跨对话结构守卫（`maxActiveChildren`、`maxDepth`/`remainingDepth`、基于父池边界单调收敛的 `toolPool`、`delegation.inheritSkills`、`not-descendant` 取消隔离与四不变量 `reparent`）、对称出生入口（`createSession` / `conversations.create` / `conversation_spawn` 统一支持 `skills`、`instructionPreset` 与 `metadata` 透传，配合两阶段短锁 `resolveSpawn`）、`session.updateMetadata` 顶层 Merge-Patch 原子更新、存储层跨会话安全点分叉 `server.forkSession`、单一原子热更新 `server.updateSurface(patch)`（含全分支引用完整性校验、绑定 `SkillLoader` 单写者 `409 skill-loader-managed`、闭包热换 `retired` 排空、`AsyncLocalStorage` 重入守卫与兼容会话 `BINDING_KEY` 同步推进）、纯结构 `implementation_hash` v6（软文案/技能增删改冷开零 409）与三维解耦配额。
2. **Layer 2 — 11 相位 ReActLoop、单一五车道 ToolScheduler、保 KV Cache 技能加载与正交 Directive**：单一自动重叠异步调度器（零业务 Schema 注入、`background_task` 按后台资格及活跃任务按需保持挂载、`task_board` 第 1 车道零槽位读写、全领域工具 `reportProgress` 实时上报、三处派发前原子复核 `tool-disabled`/`tool-changed` 与第 7 层统一 `[task_board_notice, tool_changes_notice]` 增量通知），通过五车道协同执行；Turn-Start 锁定不可变 `HostSurfaceSnapshot`（含核心工具与内存 `skills`），Layer 3 与 `load_skill` 严格执行 `pinnedSurface.skills ∩ effectiveAllowedSkillIds`（`<= 32 KiB` 内联，`> 32 KiB` 原始 UTF-8 `body` 经 `addressDisplay` + `p1.` 续读预览），超预算或 `search_only` 采用非静默两阶段披露（`<available_skills mode="search" total="N">` 命名空间摘要 + 首轮恒定挂载 `search_skills` 与 `load_skill`），终态自封顶 `read_artifact`；正交 `Directive = Control × BehaviorSet` 支持针对任意 `conversationId` 的幂等控制与 `Paused` 受控驻留态。
3. **Layer 3 — 可配置双模式非侵入 `sideband` 原语、成对合成跨对话协作与宿主 `postEvent`**：`conversation.sideband` / `probe` / `SettleProbe` / `compaction` 支持 `toolsMode: 'inherit' | 'disabled'`（默认 `'inherit'` 原样复用有效 `tools` + `tool_choice: 'none'` 命中 100% Prefix KV Cache；`'disabled'` 省略 `tools` 与 `tool_choice` 并将闭合历史中的工具调用/回执确定性折叠为纯文本块以适配三协议与省 Token）；`conversation_ask`（双端留痕）、`conversation_send`（四态零丢弃自动唤醒）与宿主异步事件 `postEvent`（`coalesceKey` 原地合并、三态 `wake`、严格保护 `Paused` 与在途 `ask_user`）统一以 `synthetic: true` 成对工具记录合入（严禁伪造 `role: 'user'`）；`conversation_observe` 在 `BatchAdmit` 同步检环（`deadlock-detected`）并按拓扑可见性零采样附带目标 `activeHeadline` 与 `taskBoard` 进度摘要。
4. **Layer 4 — 闭合单元寻址与 Schema 驱动选择性跨度压缩**：将分支历史切分为不可分割的 `ContextUnit`（`u_1..u_N`），通过紧凑输出预算（`<= 4096`，可选 `toolsMode`）的 `sideband` 产出并校验连续完整分区 `CompactionPlan`（支持 `compact({ focus })` 重点保留提示与抢占在途无焦点后台软水位压缩，回执显式标注 `scope: "replaced_history_only"`）；采用 75% 异步单飞触发 / 95% 阻塞单飞复用 + `CompactionView + RawTail` 无锁尾拼接、`rewind` 视图继承以及 0 模型调用的 `[startUnitId, endUnitId]` 坐标精读 `recall_context`。
5. **Layer 5 — 持久化 HITL 待回复通道 `session.interactions`、完整只读轨迹闭环与 15 事件有界 `watch`**：基于 `interaction:<interactionId>` 持久记录的推/拉非破坏性待回复通道，统一承载零槽位 `ask_user` 与立即释放并发槽位的 `tool_approval`；`Session` 与 `SessionInspector` 同步提供 `branches()`、`turns(opts?)`、`messagesPage`、`messageSummaries`、`toolFacts(opts?)`、`toolFactsByRefs` 与受控防符号链接验签 `readArtifact(ref, opts?)`；`session.watch` 采用有界队列（`128` 条 / `1 MiB`）实时推送 `snapshot`/`activity`/`delta`/`turn_*`/`conversation_state`/`tool`/`tool_progress`/`interaction`/`task_board`/`compaction_*`/`tools_changed`/`skills_changed` 共 15 类标准事件，溢出时以 `503 slow-observer(lastCommitSeq)` 显式结流。

## 公开导出入口（`src/index.ts`）

包根 `solaris-agent`（对应 `dist/src/index.js` 与 `dist/src/index.d.ts`）仅暴露装配、会话与交互控制所需的稳定表面，不暴露内部 `Journal` 或实现类：

| 类别 | 导出符号 | 说明 |
|---|---|---|
| 运行时入口 | `createAgentServer`、`Session`、`SessionInspector`、`SESSION_SCHEMA_VERSION`、`DEFAULT_READ_ARTIFACT_LIMIT`、`MAX_READ_ARTIFACT_LIMIT` | 校验 Profiles、模型目录、核心工具、动态 `toolGroups`、`skills`/`skillLoader` 及可选 `storage` 布局/锁配置，获取 `O_CLOEXEC` 排他锁并返回 `AgentServer`（支持非阻塞异步 `openSession(sessionId, { signal? })`/`forkSession`/`deleteSession`、逐项容错 `listSessionSummaries()`、100% 无锁只读 `inspectSession(sessionId)`、`createSession`、`listTools`、`listSkills`、`updateSurface`）；`Session` 提供 `updateMetadata`，并与 `SessionInspector` 均暴露 `branches`/`turns`/`messagesPage`/`messageSummaries`/`toolFacts`/`toolFactsByRefs`/`readArtifact` |
| Agent Skills 工具 | `createSkillLoader`、`parseSkillMarkdown`、`parseSkillDir`、`discoverSkills`、`isValidSkillId`、`isValidSkillPattern`、`isValidSkillPrefixFilter`、`matchesSkillPattern` 及容量常量 | 实时内存 `SkillLoader`（多根+`transform`+`staticSkills`、单飞合并 `reload()`、零依赖去抖 `lstat` 监听与 1-to-1 延迟绑定）、零依赖 `agentskills.io` 解析发现工具与纯 ASCII 校验器 |
| 协议适配 | `defaultProtocol`、`chatCompletions`、`openaiResponses`、`anthropicMessages`、`estimateInputTokens` | 内置三模型流式协议（支持薄层装饰器组合、来源 `<providerId>/<modelId>` 推理签名隔离、四断点缓存与多条 Layer 7 通知折叠）及视觉瓦片感知的输入 Token 估算器 |
| 声明工厂 | `defineProfile`、`defineTool`、`defineMcpTools`、`McpToolSource`、`LAYER7_NOTICE_NAMES`、`intersectGroupPatterns`、`isValidGroupPattern` | 声明统一 `ProfileDefinition`（含 `toolPool`、纯声明式 `knowledge`、`delegation.inheritSkills`、`onBeforeSettle`/`settlePresets`、`taskBoard` 与 `compaction.toolsMode`）、本机工具与 stdio MCP 工具源 |
| 错误类型 | `ServiceError`、`ModelError` | 携带稳定 `code`、HTTP 状态提示与受限详情的结构化错误类 |
| 公开句柄与核心类型 | `AgentServer`、`OpenSessionOptions`、`UpdateMetadataOptions`、`BranchSummary`、`TurnsQueryOptions`、`ToolFactsQueryOptions`、`ArtifactKind`、`ReadArtifactOptions`、`ArtifactSlice`、`SkillLoader`、`SkillLoaderOptions`、`SkillWatchOptions`、`SkillReloadResult`、`SkillReloadEvent`、`SkillSurfaceSink`、`InspectorSessionView`、`SessionSummary`、`MessagesPageOptions`、`MessagesPage`、`MessageSummariesOptions`、`MessageSummary`、`MessageSummaryPage`、`ToolFactsByRefsOptions`、`ToolFactsByRefsResult`、`UpdateSurfacePatch`、`UpdateSurfaceResult`、`SkillDefinition`、`DiscoveredSkill`、`ParsedSkill`、`SkillSummary`、`ListSkillsFilter`、`SkillDisclosurePolicy`、`SkillInheritancePolicy`、`ResolveSpawn`、`SpawnResolveContext`、`SpawnResolution`、`ToolGroupUpdate`、`ToolGroupSnapshot`、`ListToolsFilter`、`ServerToolView`、`SessionToolView`、`SessionToolStatus`、`OverrideScope`、`SessionOverridesPatch`、`SessionOverridesView`、`ConversationToolPool`、`ToolPoolOptions`、`SidebandToolsMode`、`Layer7Notice`、`AnnouncedToolPool`、`StorageOptions`、`ForkSessionOptions`、`ConversationHandle`、`ConversationRegistryHandle`、`InteractionChannel`、`DirectiveControl`、`DirectiveBehavior`、`SettlePolicyFn`、`TaskBoardRecord`、`SidebandSpec`、`ProbeResult`、`WatchEvent` 等 | 供宿主类型安全调用的只读接口、实时技能加载、索引化轨迹读路径/无锁检视 DTO、热更新/覆盖输入与投影视图类型 |

## 源码模块分层与目录导航（6 层无环 DAG）

源码位于 [src/](src/README.md)，按严格 6 层单向依赖组织，每个代码目录（含最小叶子目录）均维护对应的 `README.md`：

| 层级 | 模块目录 | 架构位置与核心职责 |
|---|---|---|
| L0 | [src/errors/](src/errors/README.md) | 错误契约：`ServiceError` 与 `ModelError` 类型定义与稳定错误码边界 |
| L0 | [src/util/](src/util/README.md) | 零业务状态的横切基础函数：JSON 校验与规范序列化、UUID 生成与可注入时钟 |
| L1 | [src/definitions/](src/definitions/README.md) | 纯声明工厂与共享基础 DTO：`defineProfile`、`defineTool`、`Provider` 目录、Agent Skills 声明与 `SKILL_ID`/`SKILL_PATTERN` 校验器（`skill`）、配置标量及零依赖内容/黑板 DTO（`content`、`taskBoard`） |
| L1 | [src/records/](src/records/README.md) | Schema v6 正交键空间持久记录语义与重放校验（`change`、`message`、`branchMetaView`［含 `preparedArtifactRef`/`resultBodyArtifactRef`/`allPhysicalRequests`］、`metaIndex`［共享 Unicode 摘要、预水合 `resultBody` 捕获与 `OverlayRecords`］、`conversation`［含 `updatedAt` 与严格 Merge-Patch 校验］、`taskBoard`、`synthetic`、`interaction`、`timeline`［含 `pointReady`］、`closure`、`attempt`、`binding`） |
| L2 | [src/storage/](src/storage/README.md) | 物理存储层：声明式 `StorageOptions`/`layout`（默认 `'per-session-dir'` + 中性 `.lock`，零 `.skill-blobs`/`skills.json`）、`node:sqlite` 双粒度 `VolumeLock`、O(working_set) 惰性前缀异步 `Journal`、`SecondaryMetaIndex`/`LazyBranchView`、`journalCodec`、浅结果水合 `response`、索引 v4（`journalIndex`，保留 2 代 + Windows 时间戳兼容）与非阻塞异步 `fork` |
| L2 | [src/llm/](src/llm/README.md) | 内置三线协议适配（`chat-completions`、无状态无损 `openai-responses`［支持 `reasoning_text`/`summary_text` 往返与 Layer 7/`synthetic: true` 出站 `user` 投影］、四断点缓存 `anthropic-messages`）、来源模型签名隔离、多模态编码、双上限 SSE 解码与 L2 单次尝试原语（`attempt`） |
| L3 | [src/surface/](src/surface/README.md) | 统一不可变版本化宿主表面：`HostSurfaceSnapshot` 与 `skills`/`listServerSkills`（`snapshot`）、实时内存 `SkillLoader` 及 `SkillSurfaceSink` 解耦（`skillLoader`）、零依赖 `agentskills.io` 解析与发现（`skillParser`）、中性 `ToolPool` 与三层 6 态求值（`toolPool`）、纯内存技能权限与非静默两阶段披露（`skills`）和纯结构 `version: 6` 实现指纹及引用完整性守卫（`implementation`） |
| L4 | [src/runtime/](src/runtime/README.md) | 五层统一执行内核总入口，直接承载内聚单文件 ESM 模块 [taskboard.ts](src/runtime/taskboard.ts)、[interaction.ts](src/runtime/interaction.ts) 与 [sideband.ts](src/runtime/sideband.ts) |
| L4 | [src/runtime/prompts/](src/runtime/prompts/README.md) | 随包分发的 8 份系统提示词资产（`foundation/`、`scheduling/`、`runtime/`、`compaction/`、`interaction/`） |
| L4 | [src/runtime/tools/](src/runtime/tools/README.md) | 零同级依赖的工具基础设施：参数/证据/图片附件持久引用、回执投影、Schema 校验、超时看门狗、MCP stdio 客户端与工具源（`mcp`/`mcpTool`）、`CallRecord`（含 `effectUncertain`）与 `submit_turn_output` |
| L4 | [src/runtime/scheduler/](src/runtime/scheduler/README.md) | Layer 2 五车道 `TurnScheduler`、`SchedulingTurn`、调度前缀与 `<tasks>` 投影（`scheduleProjection`）、后台任务管理器与 `background_task` 控制面 |
| L4 | [src/runtime/context/](src/runtime/context/README.md) | Layer 4 上下文与发现：内置工具注册表（`registry`）、消息组装与折叠、不可分割 `ContextUnit`、选择性压缩计划（`compactionPlan`）、`FrozenRequest`、`selection` 能力装配、纯内存延迟工具/技能发现及 0 模型调用 `recall` |
| L4 | [src/runtime/collaboration/](src/runtime/collaboration/README.md) | Layer 3 跨对话协作：`inbox`、`DependencyWaitGraph` 同步检环与五个正交协作工具（`spawn`/`observe`/`ask`/`send`/`cancel`） |
| L4 | [src/runtime/execution/](src/runtime/execution/README.md) | Layer 2 统一 11 相位 ReActLoop 执行引擎：解耦为 `types`、`quotas`、`compaction`、`boundary`、`sampling`、`builtins`、`dispatch`、`settle`、`recovery` 与精简编排器 `turnDriver` |
| L5 | [src/observation/](src/observation/README.md) | 零副作用只读视图投影（含 `branches`/`turns`/`toolFacts`/`readArtifact`［`artifacts.ts`］/`messagesPage`/`messageSummaries`/`toolFactsByRefs`/`InspectorSessionView`/`SessionSummary`、全物理分支 `usage` 与活动/工具事件）与 15 事件有界 `WatchStream`（含 `skills_changed`） |
| L5 | [src/session/](src/session/README.md) | 精简 `Session` 门面（`LazyBranchView` + `OverlayRecords`，含 `updateMetadata` 与完整只读轨迹）、无锁只读 `SessionInspector`、`ConversationHandle`、`ConversationRegistry`、正交 `Directive`、三层覆盖、时间线 `rewind`/`rebind`、外部事件 `postEvent` 与活跃尝试跟踪 |
| L5 | [src/server/](src/server/README.md) | 进程内服务宿主：`createAgentServer` 非阻塞异步生命周期与 `SkillLoader` 1-to-1 延迟绑定（`agentServer`）、100% 无锁只读扫描与钉死检视（`sessionReadOnly`）及单一原子热更新编排（`surfaceUpdate`） |

辅助目录：

- [openspec/](openspec/README.md)：TypeScript 原生运行时规格与 Layer 1–5 语言实施变更记录。
- [examples/](examples/README.md)：基于 `node:http` 的 HTTP/SSE 与 HITL 参考交付层。
- [scripts/](scripts/README.md)：源码外 tarball 消费校验与异步调度基准脚本。
- [test/](test/README.md) 与 [test/fixtures/](test/fixtures/README.md)：全量单元、集成与真实子进程 `SIGKILL` 崩溃恢复测试套件。
