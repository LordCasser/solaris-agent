# native-runtime Specification

## Purpose

规定 Solaris Go SDK 的原生实现约束：模块路径 `github.com/LordCasser/solaris-agent/go`（根包 `solarisagent`，Go `>= 1.24`）的公开导出面、由 Go 编译器强制隔离的 `go/internal/` 严格 6 层无环 DAG、基于 `context.Context` / `sync.Mutex` 短锁与确定性 goroutine 回收的并发提交模型、统一错误契约（`*ServiceError` / `*ModelError`）、独立可选子模块 `github.com/LordCasser/solaris-agent/go/mcp` 的 MCP 依赖边界、跨平台声明式存储引擎以及 Layers 1–5 全部能力在 `go/` 内的模块落点。共同功能、公开语义、幂等、停止、冻结请求、旁路采样、选择性压缩、HITL 交互与崩溃恢复语义由根 OpenSpec 规定；本规格仅说明 Go 如何兑现它们，链接[根共享规格](../../../../openspec/specs/)，不复制共同行为条款。

本规格按语言分层引用：[multilanguage-sdk](../../../../openspec/specs/multilanguage-sdk/spec.md)、[conversation-runtime](../../../../openspec/specs/conversation-runtime/spec.md)、[async-execution-engine](../../../../openspec/specs/async-execution-engine/spec.md)、[sideband-and-collaboration](../../../../openspec/specs/sideband-and-collaboration/spec.md)、[context-compaction](../../../../openspec/specs/context-compaction/spec.md)、[human-interaction](../../../../openspec/specs/human-interaction/spec.md)、[session-service](../../../../openspec/specs/session-service/spec.md)、[session-configuration](../../../../openspec/specs/session-configuration/spec.md)、[tool-conversations](../../../../openspec/specs/tool-conversations/spec.md)、[timeline-branches](../../../../openspec/specs/timeline-branches/spec.md)、[model-catalog](../../../../openspec/specs/model-catalog/spec.md)、[usage-statistics](../../../../openspec/specs/usage-statistics/spec.md) 与 [conversation-delegation](../../../../openspec/specs/conversation-delegation/spec.md)。

实现位于 `go/`（主模块 `github.com/LordCasser/solaris-agent/go`，可选 MCP 子模块 `github.com/LordCasser/solaris-agent/go/mcp`），仅交付进程内 SDK；最小 HTTP/SSE 参考交付层位于 `go/examples/http_server/`（不构成公开 SDK 契约）。

## Requirements

### Requirement: 公开模块边界、`internal/` 强封装与可选 `go/mcp` 子模块
Go SDK SHALL 通过模块根 `package solarisagent`（`github.com/LordCasser/solaris-agent/go`）暴露全部稳定装配、声明工厂、错误契约、句柄、协议接口与冻结常量（含 `SessionSchemaVersion = 7`、`ReasoningEfforts`、`RuntimeEventKinds`、`PersistentRuntimeEventKinds`、`TransientRuntimeEventKinds`、`Layer7NoticeNames`、`ReservedToolNames`、`CollaborationToolNames`、`RetryableModelCodes`、`TransportSources`、`InvalidStreamReasons`、工具输出限幅常量与 `ResolveSingleToolOutputLimit` / `ResolveToolOutputLimit`、`DefineProfile` / `DefineTool` / `DefineMCPTools` / `MCPClient` / `MCPConnector` / `CreateAgentServer` / `CreateSkillLoader` / `DiscoverSkills` / `ParseSkillDir` / `ParseSkillMarkdown` / `NewDefaultProtocol` / `EstimateInputTokens` / `ResolveEffectiveProvider` / `ModelBindingHash` / `UseClock`），严禁暴露遗留别名（不导出 `PostEvent`、`PostEventOptions`、`ConversationHandle.Close`、`ConversationRegistry.Close`、`MaxActiveChildren`、`OverrideInherit`）。全部 11 个有状态句柄（`AgentServer`、`Session`、`ConversationRegistry`、`ConversationHandle`、`SessionInspector`、`SkillLoader`、`InteractionChannel`、`InteractionSubscription`、`WatchStream`、`SidebandCommit`、`DefaultProtocol`）SHALL 在根包中以不透明定义结构体包装私有指针，零泄漏内部协调方法；全部内部实现层 SHALL 位于 `go/internal/` 下由 Go 编译器阻止外部模块导入。可选官方 Go MCP SDK（`github.com/modelcontextprotocol/go-sdk`）SHALL 仅存在于独立可选子模块 `go/mcp/`（`github.com/LordCasser/solaris-agent/go/mcp`），该子模块仅导入公开 `package solarisagent`（零 `go/internal/...` 导入），核心 `go/go.mod` 不得引入 MCP SDK 依赖；若宿主传入未绑定 `Connection` 且未配置 `Connector` 的 `MCPToolSource`，`CreateAgentServer` 返回 `400 unsupported-capability { capability: "mcp" }`。全部 8 份运行时提示词 Markdown 资产 SHALL 通过 `//go:embed` 随包编译内嵌，无运行时工作目录相对路径依赖。

#### Scenario: 源码目录外以独立 Go 模块消费核心与可选 MCP 子模块
- **WHEN** 外部 Go 模块仅依赖 `github.com/LordCasser/solaris-agent/go`（未引入 `go/mcp`）
- **THEN** 可通过 `solarisagent` 根包完成服务装配、执行、崩溃恢复与冷重开读取，且尝试导入 `github.com/LordCasser/solaris-agent/go/internal/...` 在编译期被 Go 工具链拒绝；需要 stdio MCP 时单独引入 `github.com/LordCasser/solaris-agent/go/mcp` 注入 `StdioConnector` 即可接入

### Requirement: 严格 6 层无环源码 DAG 与零向上导入守卫
Go SDK SHALL 在 `go/internal/` 内维护严格 6 层单向依赖架构（`L0: errors, util` ← `L1: definitions, records` ← `L2: storage, llm/*` ← `L3: surface` ← `L4: runtime/*` ← `L5: observation ← session ← server` ← 根门面 `solarisagent`），并由自动化 `go/parser` AST 与 `go/types` 导出审计测试强制守卫：
1. 全模块 `0` 向上依赖、`0` 循环依赖，且 `go/mcp` 对 `go/internal/...` 保持 `0` 导入；
2. L1（`internal/definitions`、`internal/records`）严禁导入磁盘、网络或子进程 I/O 标准库（`os`、`net`、`net/http`、`os/exec`、`syscall`、`golang.org/x/sys`）；
3. L2 `internal/llm` 严守层内无环依赖 `llm/projection -> llm/wire -> llm/{chat,responses,anthropic} -> llm/estimate -> llm`，零向上导入 `runtime/`；
4. L3 `internal/surface` 零导入 `internal/storage` 与 `internal/llm`；上下文输入校准业务策略归位 L4 `internal/runtime/context`，L2 `internal/storage` 仅提供无策略单调样本与 `activeCompactionCommitSeq`；
5. L4 `internal/runtime` 遵守 `prompts/scheduler/taskboard/tools -> host -> context/interaction -> sideband -> collaboration -> execution` 严格偏序，`internal/runtime/execution` 作为单 Go 包多文件组织零包内环；
6. L5 严格遵守 `server -> session -> observation` 单向链路。

#### Scenario: 自动化 AST DAG 与导出审计测试拦截跨层违规和内部类型泄漏
- **WHEN** 运行 `go test ./...` 执行包依赖图与公开符号导出静态守卫
- **THEN** 全部 `go/internal/...` 包严格落于声明层且仅依赖下层或同层允许前驱，L1 零 I/O 导入，L3 零 `storage`/`llm` 导入，`go/mcp` 零 `internal/` 导入，且 `package solarisagent` 零内部类型或遗留别名泄漏

### Requirement: 跨平台声明式存储布局、双粒度排他锁、Schema v7 日志与可重建派生索引
Go SHALL 在 `go/internal/storage/` 实现持久化引擎并满足全部存储与恢复契约：
1. `StorageOptions` 默认 `lockScope = "volume"`、`lockFile = ".lock"`、`layout = "per-session-dir"`、`sessionsDir = "sessions"`、`journalFile = "journal.jsonl"`（兼容 `flat` 与空 `sessionsDir`），建目录或加锁前执行严格同步校验（含字节长度、保留后缀、Windows 非法字符与保留设备名 `reason: "reserved-device-name"`，违规零触盘返回 `400 invalid-server-config`），并在取得卷锁后零写入探测相反布局冲突（返 `409 storage-layout-mismatch`）；
2. `VolumeLock` 使用 `f.SyscallConn()` 搭配 `golang.org/x/sys` 跨平台非阻塞排他文件锁（Unix `unix.Flock` + `O_CLOEXEC` + 加锁后 `os.SameFile` 过期 inode 校验与重试，Windows `windows.LockFileEx`）搭配进程级规范键集合 `owners`，支持 `volume`（`409 volume-already-open`）与 `session`（`409 session-already-open`）双粒度；打开/删除/分叉既有会话 `createDir = false` 不复活空目录；大小写不敏感文件系统通过底层 `FileIdentity`（Unix `(dev, ino)` / 非 Unix 小写规范路径）拦截活会话与删除中会话的大小写别名返 `409`，冷打开/分叉/删除校对持久化 `session:meta.sessionId` 失配返 `404 session-not-found`；
3. `Journal` 强制 `SESSION_SCHEMA_VERSION = 7` 预检（不符返 `409 session-schema-unsupported { found, supported: 7 }`），单行上限 `1 MiB`，写入采用单行 `Write + Sync` 原子追加；支持 `OpenPinnedReadOnly` 零副作用单句柄只读快照（忽略未换行半尾行、零目录创建、零修尾、零写索引）；可重建派生侧车索引（`index/manifest.json` + 保留最新 2 代的 `index/g/<sha256>.idx`）搭配内存 `SecondaryMetaIndex`（含 `activeDelegationsByTurn` 实现 O(本轮委派) 零历史 `pread` 查询），原始行 SHA-256 损坏立返 `503 corrupt-session`，索引漂移自动流式全量重建；
4. 所有确定性指纹与摘要（`modelBindingHash`、`implementationHash` v7、`toolFingerprint`、幂等键、规范摘要与 CAS 附件）经 L0 `util.CanonicalJSONBytes` 递归按键排序且禁用 HTML 与 `U+2028`/`U+2029` 转义（`<`/`>`/`&` 原样编码），数值解码经 `DecodeStrictJSON`（`UseNumber` + 尾垃圾拒绝）与 `ParseSafeNonNegInt`（`math/big.Rat` 精确检验 `<= 2^53 - 1` 整数）保证跨语言黄金测试向量逐字节一致。

#### Scenario: 真实子进程 `SIGKILL` 崩溃恢复与跨进程会话级排他锁并发
- **WHEN** 独立子进程在工具执行或分批子树关闭途中收到 `SIGKILL`，或两个进程以 `lockScope = "session"` 并发访问同 `dataDir` 的不同会话并对活跃源历史安全点执行只读 `ForkSession`
- **THEN** 进程退出后 OS 立即释放文件锁，新进程冷开通过两阶段 `Recover()` 确定性收敛（含 `subtree-close:*` 与 4 类 `delegation:*` 状态）；不同会话零冲突并发，同会话争用返 `409 session-already-open`，活跃源历史 `ForkSession` 零锁零副作用完成分叉

### Requirement: 短锁并发模型、无死锁锁序、四动词生命周期与统一五动词句柄
Go SHALL 以 `sync.Mutex` 短锁保护内存状态，以关闭重建广播通道（close-and-replace broadcast channel）实现可取消等待，以 1-缓冲通道信号量承载可取消的异步互斥锁（`updateMu`、`reloadMu`），严禁持锁执行网络 I/O、磁盘扫描或外部异步回调（`resolveCredential` / `resolveSpawn` / `onComplete` / `onBeforeSettle` / `onReload` / `onInteraction` / `outputValidate` / 工具 `Execute`，均传入剥离提交令牌的 `WithoutCommitLock(ctx)`）。同步纯策略回调 `Custom` `BindingFallbackFn` 在短锁内以 `defer recover()` 与零 `unsafe` 混合重入守卫（`context.Context` 令牌 + 活跃回调作用域 goroutine-ID 兜底）保护，任何重入 `UpdateSurface` / `SetOverrides` / `SkillLoader.Reload` 的调用均立即返回 `409 reentrant-surface-update` 而不自死锁。全局严格维护无环锁序 `updateMu -> lifecycleMu -> ascending session.stateMu -> surfaceMu`、`session.stateMu -> driversMu -> driver.stateMu`、`session.stateMu -> waitGraphMu` 与 `session.stateMu -> watchHubMu -> observerMu`：
1. 四动词生命周期语义严格分离：`Close(ctx)` 仅释放进程内资源句柄（`AgentServer` / `Session` / `SessionInspector` / `SkillLoader` / `WatchStream`），`ConversationHandle` 与 `ConversationRegistry` 不提供 `Close()`；`Cancel(ctx)` 仅停止在途工作保留 `persistent` 对话可用；`Terminate(ctx)`（及内置工具 `conversation_terminate`）经 `<= 512 KiB` 可恢复分批提交与持久 `subtree-close:<targetId>` 屏障终结当前分支非根子树（根对话保护 `409 cannot-close-root`）并释放 `maxOpenChildren` 槽位；`DeleteSession(ctx, id)` 删除静止会话持久数据；
2. `ConversationHandle` 暴露统一 5 动词（`Submit` / `Steer` / `Interrupt` / `Directive` / `Cancel`）、非唤醒结构化 `Configure(ctx, patch)`（使用零值为 `Unspecified` 且支持 Go 1.24 `json:",omitzero"` 的泛型三态 `Override[T]`，返回 `{ conversation, applied, model, effort?, maxOutputTokens? }`）、`Terminate`、`PostToInbox` 与单对话零轮询 `WhenIdle(ctx)`（按 `cid` 追踪活跃驱动、内存关闭屏障、在途 `sideband`/`probe` 与 `compactor`，不受忙碌兄弟阻塞；`ctx` 超时返回包装 `context.DeadlineExceeded` 的 `408 timeout`）；
3. `Session.Resume(ctx, conversationID)` 传入空字符串 `""` 默认聚焦前景对话；`Session.ResumeAll(ctx)` 在单次短锁内按 ASCII 升序完成配额与 `bindingFallback` 预检并原子状态提交（零半恢复态），释锁后启动驱动并排空队列；
4. 所有后台 goroutine（驱动、五车道工具、后台任务、压缩器、HITL 超时器、SkillLoader 监听）均绑定明确取消上下文与 `sync.WaitGroup` 并内建 `defer recover()` 防止用户回调 panic 击穿宿主进程；`Session.Close` 先置位 `resourcesClosing`、唤醒 `WhenIdle` 并在内部关机窗口通过 `WithStateForShutdown` 排空所有写盘 goroutine 后，再置 `st.closed = true` 并释放 `VolumeLock`，全套件在 `go test -race ./...` 下零数据竞争、零 goroutine 泄漏；`WatchStream` 与 `InteractionSubscription` 采用有界环形队列 + `Next(ctx)` / `Events(ctx) iter.Seq2[T, error]` / `Close()` 契约。

#### Scenario: 排队工具打断无死锁与并发关闭安全唤醒 `WhenIdle`
- **WHEN** `maxConcurrentTools = 2` 下存在排队慢工具时发起带 `cancel_running_tools` 的 `Interrupt`，或 `WhenIdle` 等待在途 `probe` 时并发调用 `Session.Close`
- **THEN** 提交锁在中止调度前已释放零自死锁；`Session.Close` 立即安全唤醒挂起在 `WhenIdle` 的调用方并排空全部后台 goroutine，`-race` 检测零告警

### Requirement: 解耦三协议流式引擎、Layers 1–5 完整运行时与 Pre-1.0 黄金一致性
Go SHALL 在 `go/internal/llm/`、`go/internal/surface/`、`go/internal/runtime/` 与 `go/internal/observation/` 完整兑现全部 12 项 `@1.0.0` 共同契约：
1. **L2 三内置流协议与代理/重试/估算**：内置 `chat-completions`、无状态 `openai-responses`（`store: false` + `reasoningFormat: "content"|"summary"`）与 `anthropic-messages`（四断点缓存、同源签名门控与 `last_pure_user_idx`），支持单逻辑 Provider 多协议模型覆写（`ResolveEffectiveProvider`）、统一 `ProxyConfig`（`None`/`Env`/`Custom` + 跨语言 `noProxy` + 407 映射）、步内 `Profile.limits.modelRetry`（等幅抖动 + `Retry-After` + 0ms `ctx` 抢占）、默认零 `stderr` 封闭 16 枚举 `INVALID_STREAM_REASONS`、共享 4 步 `llm/projection`（含 `role: "event"` 投影、`buildProtocolToolIDMap`、`sanitizeWireToolArguments`）及协议感知 `EstimateInputTokens`；
2. **L3 不可变表面、`SkillLoader` 与回落**：`HostSurfaceSnapshot` 代次缓存 O(1) 只读 `ModelDefaults()`（含 `fallbackEffort`）、开放式 `BindingFallbackPolicy`（`Fallback`/`Strict`/`Custom` 区分在线与冷开相位）、深拷贝隔离只读目录（`Profiles()` 关服返 `503 server-closed`）、基于 `gopkg.in/yaml.v3` 的零符号链接 `agentskills.io` 解析与纯内存 `SkillLoader`（多根、`transform`、`staticSkills`、防抖 `lstat` 监听与 singleflight `Reload`）、原子热收窄 `UpdateSurface` 与 descriptor v7 `implementationHash`；
3. **L4 统一执行内核**：11 相位 `ReActLoop`、`BoundaryCommit`（含 `route_handoff` 与主采样上游 `context-overflow` 单次 `BlockingCompact` 重发）、五车道 `ToolScheduler`（3 点执行前复检 + `background_task`）、`jsonschema/v6` 参数与 `outputSchema` 校验、10% 上下文自适应工具输出限幅与 `p1.` `read_artifact`、8 层上下文组装 + 4 段工具序 + L4 O(1) 动态输入校准 + OpenAI `strict: true` 闭合单元前缀二分压缩 + `recall_context`、双模式 `sideband`/`probe` + `SidebandCommit.RecordEvent`（9 持久 + 3 瞬态原生 `role: "event"` + `idle => stagedEvents == []`）、8 个内置协作工具（3 档单调粘性挂载）+ 监督树与 `delegation:<callRef>` 解耦（`1 delegation = 1 dedicated Turn`、`CompletionGate` Step ②、`WUNTRACED`/`SIGTTIN`/QNX/OTP `DOWN`、`DependencyWaitGraph` `409 deadlock-detected`）、可选 `TaskBoard` 与持久化非破坏性 `InteractionChannel`；
4. **L5 只读观测与黄金验收**：18 类有界 `WatchStream`（128 条 / 1 MiB / `503 slow-observer`）、`usage-statistics@1.0.0`（5 维确认 + 7 字段 `cache` + `incompleteAttempts` + `503 usage-overflow`）与独立 `confirmedSessionTokensLowerBound`、完整只读轨迹 API（`Branches` / `Turns` / `MessagesPage` / `MessageSummaries` / `ToolFacts` / `ToolFactsByRefs` / `ArtifactSource` / `ReadArtifact`）与无锁 `InspectSession`，并全部通过 Pre-1.0 黄金冻结验收场景 G1/G2/G3 与 P1/P2/P3。

#### Scenario: 黄金冻结场景 G1/G2/G3 与三协议实网流式往返在 Go 下与三语言完全一致
- **WHEN** 在 Go SDK 上运行本地受控 HTTP 三协议服务并执行 G1（单档 effort 新建不发线层 `effort` 且 `fallbackEffort` 为该档位）、G2（无参 `Resume` 仅作用前景、`ResumeAll` 单锁原子配额与回落预检）、G3（`Cancel` 保留 `persistent` 子对话、`Terminate` 释放 `maxOpenChildren` 槽位与根对话 `409 cannot-close-root`）以及多轮压缩、委派与 HITL 全流程
- **THEN** 所有公开回执、错误码、线载荷、持久日志及冷重开结果与 TypeScript / Python / Rust 完全一致，且 `go test -race ./...`、`go vet ./...` 与 `staticcheck ./...` 零告警通过
