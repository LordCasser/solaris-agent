# `src/` — TypeScript SDK 源码根（6 层无环 DAG）

本目录是 `solaris-agent` TypeScript 包的源码根目录。对外公开的唯一入口为 [index.ts](index.ts)（编译后对应 `dist/src/index.js` 与 `dist/src/index.d.ts`）；内部模块按严格 6 层单向无环图（L0 → L5）直接通过显式 `.js` 相对路径导入，不设中间 Barrel 文件。

## 架构分层与单向依赖

1. **L0 — 基础契约与纯工具**：[errors/](errors/README.md)（结构化错误契约）与 [util/](util/README.md)（JSON 深拷贝与规范化、UUID、可注入时钟）。
2. **L1 — 声明模型与持久记录**：[definitions/](definitions/README.md)（纯声明工厂、`Provider` 目录、Agent Skills 声明与校验器及零上行依赖的内容/黑板基础类型）与 [records/](records/README.md)（Schema v6 正交键空间持久记录、Timeline 与重放校验；严格单向依赖 `definitions/`，零上行至 L2–L5）。
3. **L2 — 物理存储与模型线协议**：[storage/](storage/README.md)（声明式存储布局、`node:sqlite` 双粒度排他锁、JSONL `Journal`、响应去重 `response`、索引 v4 `journalIndex` 与跨会话 `fork`）与 [llm/](llm/README.md)（内置三模型流式协议、来源签名隔离与单次模型尝试原语 `attempt`）。
4. **L3 — 不可变宿主表面、实时内存 SkillLoader 与工具池**：[surface/](surface/README.md)（版本化 `HostSurfaceSnapshot` 含 `skills` 与 `listServerSkills`、统一内存 `SkillLoader` 及 `SkillSurfaceSink` 抽象回调、`AsyncLocalStorage` 提交锁重入守卫、零依赖 `agentskills.io` 解析与发现 `skillParser`、中性 `ToolPool` 与三层覆盖求值、纯内存技能权限与非静默两阶段披露 `skills` 及纯结构 `version: 6` 实现指纹与引用完整性校验）。
5. **L4 — 五层统一执行内核**：[runtime/](runtime/README.md)（以严格偏序组织 [prompts/](runtime/prompts/README.md) / [tools/](runtime/tools/README.md) → [taskboard.ts](runtime/taskboard.ts) / [interaction.ts](runtime/interaction.ts) / [scheduler/](runtime/scheduler/README.md) → [context/](runtime/context/README.md) → [sideband.ts](runtime/sideband.ts) → [collaboration/](runtime/collaboration/README.md) → [execution/](runtime/execution/README.md)，避免为单文件内聚模块拆设空洞微目录）。
6. **L5 — 只读观察、会话门面与服务宿主**：[observation/](observation/README.md)（零副作用视图投影、`branches`/`turns`/`toolFacts`/`readArtifact` 与 15 事件有界 `WatchStream`［含 `skills_changed`］）→ [session/](session/README.md)（精简 `Session` 协调门面［含 `updateMetadata`/`branches`/`turns`/`toolFacts`/`readArtifact`］、无锁 `SessionInspector` 与多对话注册表）→ [server/](server/README.md)（`createAgentServer` 生命周期、`SkillLoader` 1-to-1 延迟绑定与原子 `updateSurface`）。

## 文件与子模块说明

- [index.ts](index.ts)：包根唯一导出入口：
  - **值导出**：`createAgentServer`、`createSkillLoader`、`Session`、`SessionInspector`、`defineProfile`、`defineTool`、`defineMcpTools`、`McpToolSource`、`parseSkillMarkdown`、`parseSkillDir`、`discoverSkills`、`isValidSkillId`、`isValidSkillPattern`、`isValidSkillPrefixFilter`、`matchesSkillPattern`、`validateProvider`、`modelBindingHash`、`splitModel`、`defaultProtocol`、`chatCompletions`、`openaiResponses`、`anthropicMessages`、`estimateInputTokens`、`ServiceError`、`ModelError`、`useClock`、`clock`、`SESSION_SCHEMA_VERSION`、`DEFAULT_READ_ARTIFACT_LIMIT`、`MAX_READ_ARTIFACT_LIMIT` 及公开默认常量/辅助函数。
  - **类型导出**：`AgentServer`、`AgentServerOptions`、`UpdateSurfacePatch`、`UpdateSurfaceResult`、`SkillLoader`、`SkillLoaderOptions`、`SkillWatchOptions`、`SkillReloadResult`、`SkillReloadEvent`、`SkillSurfaceSink`、`SkillDefinition`、`DiscoveredSkill`、`ParsedSkill`、`SkillSummary`、`ListSkillsFilter`、`SkillDisclosurePolicy`、`SkillInheritancePolicy`、`SkillDiscoveryDiagnostic`、`ResolveSpawn`、`SpawnResolveContext`、`SpawnResolution`、`ToolGroupUpdate`、`ToolGroupSnapshot`、`ListToolsFilter`、`ServerToolView`、`SessionToolView`、`SessionToolStatus`、`OverrideScope`、`SessionOverridesPatch`、`SessionOverridesLayer`、`SessionOverridesView`、`ConversationToolPool`、`ToolPoolOptions`、`ToolPoolMode`、`ToolDiscoveryMode`、`SidebandToolsMode`、`ToolOwner`、`ToolDelivery`、`CreateSessionOptions`、`OpenSessionOptions`、`ForkSessionOptions`、`StorageOptions`、`UpdateMetadataOptions`、`ConversationHandle`、`ConversationRegistryHandle`、`InteractionChannel`、`ProfileDefinition`、`ProfileInput`、`CompletionPolicy`、`ToolDefinition`、`ApprovalPolicy`、`DirectiveControl`、`DirectiveBehavior`、`DirectiveOptions`、`DirectiveResult`、`SidebandSpec`、`SidebandCommit`、`SidebandOutcome`、`ProbeOptions`、`ProbeResult`、`RecoveryReport`、`RebindOptions`、`RewindOptions`、`RewindResult`、`SafePointsPage`、`InteractionRecord`、`ConversationRecord`、`SessionView`、`BranchSummary`、`TurnsQueryOptions`、`ToolFactsQueryOptions`、`ArtifactKind`、`ReadArtifactOptions`、`ArtifactSlice`、`InspectorSessionView`、`SessionSummary`、`MessagesPageOptions`、`MessagesPage`、`MessageSummariesOptions`、`MessageSummary`、`MessageSummaryPage`、`ToolFactsByRefsOptions`、`ToolFactsByRefsResult`、`ActivityView`、`UsageView`、`ToolFactView`、`WatchEvent` 等全部公开声明、控制、索引化轨迹读路径与只读视图类型。
  - 内部实现类（如 `ConversationTurnDriver`、`ConversationRegistry`、`InteractionChannelImpl`、`HostSurfaceSnapshot`、`CommitMutex`、`ToolRetirementTracker`、`Journal`、`SecondaryMetaIndex`、`LazyBranchView`、`VolumeLock`）及其私有状态不对外暴露；包根顶层不静态导入可选 peer `@modelcontextprotocol/sdk`。

| 层级 | 子目录 | 职责概要 |
|---|---|---|
| L0 | [errors/](errors/README.md) | `ServiceError` 与 `ModelError` 错误类及稳定错误码边界 |
| L0 | [util/](util/README.md) | JSON 可持久化判定与深拷贝、规范化序列化、UUID 与可注入时钟 |
| L1 | [definitions/](definitions/README.md) | 统一 `Profile`、模型服务商、Agent Skills、本机/MCP 工具与配置选项的声明工厂及静态校验 |
| L1 | [records/](records/README.md) | Schema v6 正交键空间持久记录结构（含 `SessionMetaRecord.updatedAt` 与严格 Merge-Patch 校验）、共享二级元数据 DTO（`branchMetaView`，含 `preparedArtifactRef` 与 `resultBodyArtifactRef`）、Unicode 摘要提取器与零拷贝 `OverlayRecords`（`metaIndex`）、静止安全点判据与冷重放校验 |
| L2 | [storage/](storage/README.md) | 声明式存储布局、`node:sqlite` 双粒度锁、O(working_set) 惰性前缀异步 `Journal`（预水合捕获 `resultBodyArtifactRef`）、统一 `SecondaryMetaIndex` / `LazyBranchView`、浅结果水合 `response`、索引 v4（2 代保留）与非阻塞异步 `fork` |
| L2 | [llm/](llm/README.md) | 内置三线协议适配、流式 SSE 解码、来源模型推理签名隔离、多模态编码与双上限控制 |
| L3 | [surface/](surface/README.md) | 不可变 `HostSurfaceSnapshot`、实时内存 `SkillLoader`（零依赖去抖 `lstat` 监听与 `SkillSurfaceSink` 解耦）、零依赖 `agentskills.io` 发现解析、中性 `ToolPool` 与三层覆盖求值、纯内存技能权限/两阶段披露及纯结构 v6 实现指纹 |
| L4 | [runtime/](runtime/README.md) | 五层统一执行内核（提示词资产、工具基础设施、五车道调度、任务黑板、HITL、上下文与压缩、旁路、跨对话协作与 11 相位 ReActLoop，轮次锁定不可变 `HostSurfaceSnapshot`，全热路径接通 `BranchMetaView` 零历史全表 `pread`） |
| L5 | [observation/](observation/README.md) | 零副作用只读视图投影（含 `branches`/`turns`/`toolFacts`/`readArtifact`/`messagesPage`/`messageSummaries`/`toolFactsByRefs`/`InspectorSessionView`/`SessionSummary` 与全物理分支 `usage`）与 15 事件有界 `WatchStream`（含 `skills_changed`） |
| L5 | [session/](session/README.md) | 精简 `Session` 门面（`LazyBranchView` + `OverlayRecords`，含 `updateMetadata`、`branches`、`turns`、`toolFacts`、`readArtifact`）、无锁只读 `SessionInspector`、`ConversationHandle`、`ConversationRegistry`、正交 `Directive`、覆盖层、时间线与事件投递 |
| L5 | [server/](server/README.md) | `createAgentServer` 非阻塞异步生命周期（`SkillLoader` 延迟绑定与单写者守卫、`openSession`/`forkSession`/`deleteSession`）、并发门禁、逐项容错 `listSessionSummaries`、100% 无锁只读 `inspectSession`（`sessionReadOnly`）与单一原子热更新 `updateSurface` |
