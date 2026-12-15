# `internal/server` — L5.2 `AgentServer` 宿主运行时、会话生命周期、无锁查询与表面热更新

本包位于 Solaris Go SDK 6 层无环 DAG 的 **L5.2**（`internal/server`，`subRank = 2`，单一 `package server`，零子包），仅依赖 Go 1.24 标准库、L0–L4（[errors/](../errors/README.md)、[util/](../util/README.md)、[definitions/](../definitions/README.md)、[records/](../records/README.md)、[storage/](../storage/README.md)、[surface/](../surface/README.md)、[llm/](../llm/README.md)、[runtime/](../runtime/README.md)）、L5.0（[observation/](../observation/README.md)）及 L5.1（[session/](../session/README.md)），**严格零导入根包 `solarisagent` 与 `unsafe`**（由 [dag_test.go](../dag_test.go) 自动守卫）。

## 职责边界与全局不变量

- **严格无环锁序**：`updateSem -> surfaceGate(write) -> lifecycleMu -> ascending sessionID SessionCore.mu -> surfaceMu`。绝不在持有 `lifecycleMu`、`SessionCore.mu` 或 `surfaceMu` 时执行阻塞磁盘 I/O 或条件等待，亦绝不在持有 `surfaceGate` 读槽时等待 `lifecycleBroadcaster`。
- **私有日志隔离**：`*storage.Journal` 为内部私有实现细节，`AgentServer` 及所有公开查询/句柄均不对外暴露 `*storage.Journal`。
- **启动前置校验与双锁作用域**：`CreateAgentServer` 在触碰磁盘、获取锁、连接 MCP 或绑定 `SkillLoader` 前完成全部声明式配置校验（拒绝空 `DataDir`、互斥 `Skills` + `SkillLoader`、非法 `ModelErrorPolicy` 组合返 `400 invalid-server-config { field: "modelErrorPolicy" }`、越界 `Watch` 默认队列上限返 `400 invalid-server-config`、未绑定 `MCPToolSource` 返 `400 unsupported-capability { capability: "mcp" }`、以及全量 provider/profile/tool/skill 干跑校验；`ModelErrorPolicy` 与 `Watch` 默认项均为纯运行态参数，不进入 `implementationHash` v7 且不随 `UpdateSurface` 变更，自动透传至 `CreateSession`/`OpenSession`/`ForkSession`）；按 `LockScope` 支持 `volume`（数据卷单锁）与 `session`（按会话独立 `VolumeLock`），零写入探测布局冲突（`storage.DetectStorageLayoutMismatch`），并以 1 对 1 原子绑定采纳 `SkillLoader` 快照（消除启动 TOCTOU）。
- **并发安全会话生命周期**：
  - `CreateSession`：拒绝 `retention == "ephemeral"` 根 Profile（`400 invalid-input`），经 `rtcontext.ResolveInitialBinding` 解析初始绑定并原子初始化 Schema v7 日志（`stagedEvents: []`、`rootConversationId: "main"`、`conversation-start` 安全点）；
  - `OpenSession`：取消安全（最后等待者取消时原子关闭未注册句柄并释放会话锁再返 `499 cancelled`）、同 `sessionID` 并发打开收敛、APFS 大小写别名拦截（已打开同 inode 返 `409 session-already-open`，冷会话别名经首行元数据校验返 `404 session-not-found`）、Schema v7 门禁（`409 session-schema-unsupported { found, supported: 7 }`），以及冷打开只读 `bindingFallback(PhaseOpen)`（无效回退回调标记 `compatible = false` + `coldOpenDrifted = true` 而不阻断打开，保留只读巡检与 `Cancel`）；
  - `ForkSession`：在获取 `surfaceGate(read)` 前同步注册 `forkReaders[sourceSessionID]` 以确保并发 `DeleteSession` 必须等待读取归零；在线源与冷源均经 `storage.OpenReadOnlyShared` 打开源日志（Windows `FILE_SHARE_DELETE` 兼容），在线源保留 `forkPhase`（`!ColdOpenDrifted` 用 `PhaseExecution`，否则 `PhaseOpen`）与 `destIsColdOpen`（绝不清洗冷漂移状态）；冷源在 `session` 锁域协调源锁并校验 `continuation.digest`（缺失返 `503 artifact-unavailable`）；
  - `DeleteSession`：等待 `forkReaders[sessionID] == 0`，在线删除通过 `ReserveForDeletion` + `st.ResourcesClosing = true`（锁内零 I/O）移交单飞 `Close()` 并在持锁状态下经 `storage.LockedCleanupSessionPaths` 原子重命名删除日志、产物、索引及遗留 `skills.json` / `<sid>.skills.json`（在线与冷删除均向上传播日志/核心数据删除错误为 `503 storage-failed`，且平铺空 `<sid>/` 目录仅经 `storage.RemoveEmptyDirOnly` 清理、绝不误删常规文件）；
  - `Close`：取消安全单飞幂等有序停机——在独立后台 goroutine 中持续执行完整拆解（首个调用方 `ctx` 取消仅提前返回 `499 cancelled` 而不中止停机，后续 `Close(context.Background())` 稳定等待完整拆解与锁释放）：（1）标记关闭并唤醒等待者/中止打开任务；（2）先解绑、停止监视并排干 `SkillLoader`；（3）关闭全部已打开会话并等待全部在途更新/打开/分叉/删除/只读查询归零；（4）释放残留会话锁、关闭受管 MCP 连接、最后释放卷锁。关闭后 `IsClosed()` 始终可用，其余检查/操作接口统一返 `503 server-closed`。
- **100% 无锁只读查询**：
  - `ListSessionSummaries`：零存储锁、零磁盘写，兼容 `per-session-dir` 与 `flat`；经 `storage.OpenReadOnlyShared` 打开日志与 `manifest.json`（Windows 下不阻塞并发 `DeleteSession`）；对已关闭会话采用 O(1) `manifest.json` 校验（含 `mtimeNs` 与 `ctimeNs` 联合 stat 信号校验，与 `storage` 侧一致拦截中间篡改并恢复 `mtime` 的日志）+ 增量尾部扫描（更新 `session:meta.updatedAt`、清空已置空的 `metadata`、推进消息计数），校验失败或遇 rebase/缺字段时自动回退至同一 pinned fd 的 `storage.OpenPinnedReadOnlyFile`（被篡改的 `manifest.json` 覆盖健康日志绝不误报 `corrupt`），按项容错返回 `ok` / `unsupported_schema` / `corrupt` 并跳过并发 `ENOENT`；
  - `InspectSession`：零存储锁、零磁盘写，经 `storage.OpenReadOnlyShared` 打开并在同一 pinned `(file, lastNL)` 上校验 APFS 别名（`404`）与 Schema v7（`409`），静默忽略活跃写入者的未换行半行尾部，内部对瞬态 `GenerationMissing` 自动重试一次，返回独立 `*session.SessionInspector`。
- **原子表面热更新与 `SkillLoader` 1 对 1 绑定**：
  - `UpdateSurface` 校验 `surface.CheckNotReentrant(ctx)`（`409 reentrant-surface-update`）并在已绑定 `SkillLoader` 时拦截外部 `Skills` 补丁（`409 skill-loader-managed`，允许非 skill 补丁）；
  - 未收缩时走 `surface.IsSurfaceShrunk` O(1) 快路径；收缩时在途 `pendingSpawn` 无视回退策略无条件返 `409 model-in-use` / `409 effort-in-use`，活动分支对话与排队 `pending-directive` 按 `bindingFallback(PhaseSurfaceUpdate)` 校验（自定义回调异常/无效始终 fail-closed 返 `400 invalid-fallback-binding`）；
  - 仅对更新前已兼容的会话推进 `BINDING_KEY`（v7 `implementationHash`，绝不清洗冷漂移会话），通过 `InFlightToolTracker` 返回可线性化等待的 `Retired` 通道，并向所有未关闭对话（含 `ephemeral`，不含 `closed`）广播 `tools_changed` 与 ASCII 排序的 `skills_changed`。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [options.go](options.go) | 包级选项与类型别名：`AgentServerOptions`（含可选 `ModelErrorPolicy *errorpolicy.ModelErrorPolicy` 与 `Watch *WatchServerOptions`）、`WatchServerOptions`、`CredentialResolverFn`、`CreateSessionOptions`、`OpenSessionOptions`、`ForkSessionOptions` 及对 L3 `surface` 类型的重导出（`UpdateSurfacePatch`、`UpdateSurfaceResult`、`ServerToolEntry`、`ToolListFilter`） |
| [lifecycle.go](lifecycle.go) | 写优先可取消 `SurfaceReadWriteGate`、`openingSessionEntry`、`serverLifecycle`、会话关闭钩子与登记、`acquireExistingSessionLock`/`acquireNewSessionLock`、`DeleteSession`（在线/冷删除与 APFS/遗留文件清理）及单飞有序停机 `AgentServer.Close` |
| [agent_server.go](agent_server.go) | `AgentServer` 主结构与 `CreateAgentServer`（含声明式干跑、`ModelErrorPolicy` 与 `Watch` 边界前置校验、双锁域初始化、布局探测、MCP 连接、生成 1 快照与 `SkillLoader` 原子绑定）、`CreateSession`、并发收敛取消安全 `OpenSession` 及在线/冷/历史安全点 `ForkSession`（全部向 `host.NewSessionCore` 与 `session.NewSession` 透传 `modelErrorPolicy` 和 `watchDefaults`） |
| [readonly.go](readonly.go) | 服务检查接口（`IsClosed`/`DataDir`/`Storage`/`Generation`/`ModelDefaults`/`Profiles`/`Providers`/`ListTools`/`ListSkills`/`ListSessions`）与 100% 无锁磁盘查询（经 `storage.OpenReadOnlyShared` 打开的 `InspectSession`、`ListSessionSummaries`、含 `mtimeNs`/`ctimeNs` 校验的 `manifest.json` 核验与增量尾部扫描 `tryAdvanceSummaryOverTail`） |
| [stat_bsd.go](stat_bsd.go) | Darwin/BSD 平台 `fileTimestamps` 辅助（提取纳秒 `mtimeNs` 与 `ctimeNs` 供 `verifyManifestForSummary` 校验） |
| [stat_linux.go](stat_linux.go) | Linux 平台 `fileTimestamps` 辅助（提取纳秒 `mtimeNs` 与 `ctimeNs` 供 `verifyManifestForSummary` 校验） |
| [stat_other.go](stat_other.go) | Windows/其他平台 `fileTimestamps` 辅助（提取纳秒 `mtimeNs`，`ctimeNs` 回退为 `nil`） |
| [surface_update.go](surface_update.go) | `serverSkillSink`（`surface.SkillSurfaceSink` 实现）、`AgentServer.UpdateSurface` 原子热更新主流程、候选快照构建（透传显式补丁标记 `ExplicitlySupplied*` 以零 `unsafe` 识别复用结构体上的绑定方法回调热换同时保持继承项 `execToken` 不变）、收缩校验（`pendingSpawn`/排队 `pending-directive`/预设与 `bindingFallback(PhaseSurfaceUpdate)`）、`BINDING_KEY` 同步推进与退役工具追踪 |
| [server_lifecycle_test.go](server_lifecycle_test.go) | 启动校验/布局冲突/MCP 生命周期、双锁域（`volume`/`session`）、`CreateSession` 与 Golden G1、`OpenSession` 并发收敛/取消/冷漂移、APFS 大小写别名守卫、在线/冷/历史 `ForkSession` 与并发 `DeleteSession`、缺失 `continuation.digest`（`503 artifact-unavailable`）及检查隔离/`503 server-closed` 守卫 `-race` 测试 |
| [server_readonly_and_surface_test.go](server_readonly_and_surface_test.go) | 双布局 `ListSessionSummaries`（篡改 `manifest.json` 恢复、混合健康状态）、带活跃半行尾部的无锁 `InspectSession`、`UpdateSurface` 收缩/`pendingSpawn`/回退策略/可重入拦截、工具退役排干与 `tools_changed`/`skills_changed` 广播、`SkillLoader` 热重载/外部补丁拦截/有序停机及并发生命周期竞态 `-race` 测试 |
| [server_edge_cases_test.go](server_edge_cases_test.go) | `SurfaceReadWriteGate` 写优先与取消唤醒、`ListSessionSummaries` 真增量尾部扫描/损坏尾行/中间篡改恢复 `mtime` 的 `ctimeNs` 拒检、排队 `pending-directive`/预设移除/冷漂移不清洗与 fail-closed/恢复/已关闭对话免广播、在线冷漂移源分叉、冷删除错误与平铺遗留 `<sid>.skills.json` 清理及多等待者部分取消并发打开 `-race` 测试 |
