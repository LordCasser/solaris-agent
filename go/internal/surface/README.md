# `internal/surface` — 不可变宿主表面快照、实时内存 SkillLoader、中性 ToolPool 与实现指纹（L3）

本包位于 Solaris Go SDK 6 层 DAG 的 **L3**，仅依赖标准库、`gopkg.in/yaml.v3`、L0（[errors/](../errors/README.md)、[util/](../util/README.md)）与 L1（[definitions/](../definitions/README.md)、[records/](../records/README.md)），**严格零导入 `internal/storage`、`internal/llm/*`、`internal/runtime/*` 与 L5**（由 [dag_test.go](../dag_test.go) 自动守卫）。

## 职责边界

- **零 `unsafe` 混合重入守卫（`reentrancy.go`）**：以私有 `context.Context` 键提供 O(1) 快速路径（`WithCommitLock` / `WithoutCommitLock`），叠加无堆分配 `[64]byte` `runtime.Stack` goroutine-ID 活跃回调作用域兜底（`EnterCommitCallbackScope`），确保即便同步 `Custom` 回调忽略 `ctx` 传入 `context.Background()` 也能在 `CheckNotReentrant` 立即返回 `409 reentrant-surface-update`。
- **不可变版本化快照与规范化比较（`snapshot.go`）**：`BuildSurfaceSnapshot` 对 Provider、Profile（双门禁复核 `ModelRetry` / `ContextOptions` / `DelegationOptions` / `ToolPool` / `Knowledge`）、核心与动态组工具（双门禁复核 `Replay` / `ApprovalPolicy`，拦截 32+ 保留名与 `conversation_*`、全局唯一 `409 tool-name-conflict`）、内存技能及 `DefaultProfileID`（未知返 `404 profile-not-found`）执行完整校验与深拷贝隔离；通过 `ExplicitlySuppliedStaticTools` / `ExplicitlySuppliedToolGroups` / `ExplicitlySuppliedProfiles` 区分补丁显式传入与自 `Prev` 原样继承的工具/画像（继承项直接保留原规范指针与 `execToken`，确保跨无关更新维持 `Retired` 追踪；显式传入且含回调的项在零 `unsafe` 前提下无条件视为回调更新，准确捕获复用同一结构体指针切换绑定方法接收者的热换）；规范描述符统一将顶层与模型级覆写 `endpoint.headers` 与 `auth.header` 归一化为 ASCII 小写并填平默认字段；`IsSurfaceShrunk` 覆盖 Profile、目录模型、同键 `reasoningEfforts`、`models.allowed` 与预设收窄检测；`DiffSnapshots` 将声明变更（推进 `Generation`）与纯可调用句柄热换（保持 `Generation` 并输出 `RetiredToolTargets` 供 `InFlightToolTracker` 线性排空）解耦。
- **代次缓存 `ModelDefaultsSnapshot` 与三级回落（`model_defaults.go`、`binding_fallback.go`）**：按快照代次预计算零密钥只读 `ModelDefaultsSnapshot`（含 `ProfileModelDefaults.FallbackEffort` / JSON `"fallbackEffort"`，零遗留别名），严格兑现三级 `ResolveFallbackEffort` 规则（不改变新对话出生省略 `effort` 的语义）；`ResolveBindingWithFallback` 统一治理 `surface_update`/`open`/`rebind`/`rewind`/`execution` 五相位下的 `Fallback` / `Strict` / `Custom` 策略，并在 `CustomFn` 外层自动包裹 `EnterCommitCallbackScope()` 与 `defer recover()`。
- **基于 `gopkg.in/yaml.v3` 的 `agentskills.io` 解析与实时内存 `SkillLoader`（`skills.go`、`skill_parser.go`、`skill_loader.go`）**：支持 UTF-8 BOM、CRLF、块标量缩进 `---` 防提前闭合、一级字符串 `metadata`、括号感知 `allowed-tools` 切分、`MaxSkillBodyBytes` 校验、大小写敏感 `"SKILL.md"`、`os.Lstat` 零符号链接跟随与 4 类资源枚举；`SkillLoader` 通过 L3 `SkillSurfaceSink` 接口与 L5 解耦，提供多根 + `Transform` + `StaticSkills` 合并、单飞合并 `Reload`（关后 `503 loader-closed`）、去抖 `lstat` 轮询监听（相对 `skillDir` 按 `maxDepth` 覆盖附属资源，监听触发的 `ApplySkills` 使用独立非监听上下文并在关闭/停机期抑制误报 `OnReload` 错误）、无锁 panic 免疫 `OnReload` 派发与原子 1-to-1 `Bind`/`Unbind`/`Close`。
- **中性三层 `ToolPool` 求值与四段出站序（`tool_pool.go`）**：实现 `Memory > Session > Server` 三层覆盖、6 态 `ToolStatus`、三档单调粘性协作挂载（含 `HasAnyDescendants` 覆盖 `closed` 子对话、`conversation_configure` 紧随 `conversation_spawn` 与活跃 `background_task` 保留）、纯物理 `(CommitSeq, DeclOrder, ChangeIdx)` 延迟准入排序、`ToolScheduling` 缺省并发限额按共同合同收敛为 `1`（未启用时为 `nil`），以及与三语言完全一致的 4 段出站 `Tools` 序（`Segment 1 核心 eager -> Segment 2 17 项固定内置系统序 -> Segment 3 动态组 eager -> Segment 4 已准入延迟工具`）。
- **纯结构 `implementationHash` v7 与活动分支引用完整性（`implementation.go`）**：基于活动分支 `SeedProfileIDs` 与有效 `BoundModelKeys` 计算 descriptor `version: 7` 指纹（内部延续 `"maxActiveChildren"` 键编码 `MaxOpenChildren` 保持既有 v7 卷兼容，完整剔除软文案、知识/技能、配额、上下文、动态组与未使用项），并提供 `ExtractActiveBranchSeeds` 与 `CheckActiveBranchReferentialIntegrity`（完整解析排队 `pending-directive` 的 `behaviors` 与 `reduced.behaviors`，校验 `nextBinding` 预设引用并推进投影绑定）。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [reentrancy.go](reentrancy.go) | 零 `unsafe` 混合提交锁重入守卫：`WithCommitLock`、`WithoutCommitLock`、`EnterCommitCallbackScope`、`IsInCommitLock` 与 `CheckNotReentrant`（`409 reentrant-surface-update`） |
| [skills.go](skills.go) | 纯内存规范化技能索引 `NormalizedSkill`、`CanonicalSkillDescriptor`、`NormalizeSkillDefinition`、前缀与显式 ID 校验、非静默两阶段目录披露 `EvaluateSkillDisclosure`、`SearchAllowedSkills` 按共享发现排序分页与描述符差异计算 |
| [discovery.go](discovery.go) | 工具与技能共用的 ASCII 不区分大小写排序，以及延迟工具的查询、精确组过滤和原子名称选择。 |
| [model_defaults.go](model_defaults.go) | 代次缓存零密钥 `ModelDefaultsSnapshot`、`ProfileModelDefaults`（`FallbackEffort`）、`ModelCapabilitySummary`、`ResolveFallbackEffort`（三级内置规则）与 `BuildModelDefaultsSnapshot` |
| [snapshot.go](snapshot.go) | 不可变 `HostSurfaceSnapshot`、`EffectiveSurface`、`CatalogModel`、`BuildSurfaceSnapshot`、规范化 Provider/Profile/Surface 描述符、`IsSurfaceShrunk`、`DiffSnapshots`、`InFlightToolTracker` 及深拷贝隔离读取器 |
| [binding_fallback.go](binding_fallback.go) | `BindingFallbackPolicy`（`Fallback`/`Strict`/`Custom`）、五相位统一纯解析器 `ResolveBindingWithFallback`（内建 panic 恢复与回调重入作用域）、L3 队列增量投影 `ProjectBindingDeltaL3` 与显式行为基线回落 |
| [skill_parser.go](skill_parser.go) | 基于 `gopkg.in/yaml.v3` 的 `ParseSkillMarkdown`、大小写敏感且零符号链接的 `ParseSkillDir`、多根有界 `DiscoverSkills` 与括号感知 `SplitAllowedTools` |
| [skill_loader.go](skill_loader.go) | 统一纯内存 `SkillLoader`（`CreateSkillLoader`、`SkillSurfaceSink`、多根 + `Transform` + `StaticSkills`、单飞合并 `Reload`、防抖 `lstat` 轮询监听、无锁 `OnReload` 与 `Bind`/`Unbind`/`Close`） |
| [tool_pool.go](tool_pool.go) | 三层覆盖类型（`OverrideScope`/`OverridesLayer`/`SessionOverridesPatch`/`SessionOverridesView`）、`CanonicalBuiltinToolOrder`（17 项）、`DeriveAdmittedDeferredOrder`、`EvaluateConversationTools`、`ServerListTools` 与 `ComputeToolsChangedEvent` |
| [implementation.go](implementation.go) | descriptor `version: 7` 纯结构 `ComputeImplementationHash`、`ExtractActiveBranchSeeds` 与活动分支引用完整性检查 `CheckActiveBranchReferentialIntegrity` |
| [surface_test.go](surface_test.go) | 重入守卫、快照校验与深拷贝隔离、规范化与热换排空、收窄检测、三档 `FallbackEffort`、三模式回落与 panic 恢复、YAML 解析/符号链接拦截/`SkillLoader` 监听与单飞、4 段工具序与粘性挂载以及 v7 实现指纹单元测试 |
