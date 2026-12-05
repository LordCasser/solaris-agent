# `internal/runtime/sideband` (`package sideband`) — L4.3 非侵入旁路采样与受控 CAS 写回层

本包位于 Solaris Go SDK 6 层无环 DAG 的 **L4.3**（`internal/runtime/sideband`，`subRank = 3`），严格遵守依赖方向：仅导入标准库、L0（[errors/](../../errors/README.md)、[util/](../../util/README.md)）、L1（[definitions/](../../definitions/README.md)、[records/](../../records/README.md)）、L2（[storage/](../../storage/README.md)、[llm/](../../llm/README.md) 及 `llm/{projection,wire,estimate}`）、L3（[surface/](../../surface/README.md)）、L4.0（[tools/](../tools/README.md)）、L4.1（[host/](../host/README.md)）与 L4.2（[context/](../context/README.md)）；**严禁导入 `interaction`、`collaboration`、`execution` 或 L5**（由 [dag_test.go](../../dag_test.go) 自动守卫）。

## 职责边界

- **三阶段非侵入旁路采样（`RunSideband`）与只读探针（`RunProbe`）**：
  1. **在途追踪与关机联动**：入口立即调用 `core.EnterInFlightSideband(cid)` 并在 `defer` 释放，使 `Session.WhenIdle()` 与单对话 `WhenIdle()` 准确感知在途 `sideband`/`probe`；通过零 goroutine 的 `context.AfterFunc` 联动调用方 `ctx` 与 `core.InternalContext()`。
  2. **Phase 1（短锁闭合快照与纯内存解析）**：在 `core.WithStateCtx` 内校验对话存在（`404 conversation-not-found`）、兼容门禁（`409 implementation-incompatible`）与关闭门禁（默认拒闭，只读 `AllowClosed: true` 且非 `compaction` 放行）；截取 `ClosedBoundaryIndex` 闭合历史、`activeCompactionViewId` 压缩视图与 `stagedEvents` 覆盖层，调用 `rtcontext.PartitionContextUnits`/`BuildLogicalUnits` 切分闭合单元；通过 `core.ResolveActiveBindingWithFallbackLocked(..., surface.PhaseExecution, false)` 纯内存解析生效 `(model, effort, maxOutputTokens)` 不改盘；组装双模式 `wire.ModelRequest`（`inherit` 保留锁死工具与 `tool_choice: "none"` 命中 KV Prefix 缓存；`disabled` 省略 `tools`/`tool_choice` 并经 `rtcontext.FoldToolHistoryToText` 折叠工具历史且剥离孤立 `reasoning` 块；永不附加 Layer 7 通知）；支持 `AbortIfOverBudget` 结合 L4 校准零模型调用零落盘返回 `OverBudget: true`；经 `CommitAccountingChangesLocked` 原子落盘 `request:<ref>` 与 `sideband:<cid>:<runId> (running)`。
  3. **Phase 2（锁外有界重试采样与先落盘后回调）**：按 `Profile.limits.modelRetry` 执行单请求步内重试（每尝试锁外重解析凭据、等幅抖动 + `Retry-After` 封顶、0ms `ctx` 抢占、失败尝试先落盘含部分 `usage` 后发 `attempt_retry(hadDelta: false)`，并隔离 `Protocol.Stream` panic）；armed 取消守卫（`sidebandCancelGuard`）仅在 `attempt:<ref>:<k>` 处于活态 `pending` 期间武装，严格在终态经 `core.WithStateForShutdown` 成功落盘后解除武装且退避睡眠全程保持未武装，避免并发 `Session.Close()` 遗留孤立 `pending` 尝试或产生幽灵 `:(k+1)`；校验可选 `OutputSchema`（失败返 `400 invalid-output` 仍保留用量）；在调用 `OnComplete` **之前**通过 `core.WithStateForShutdown` + `CommitAccountingChangesLocked` 原子提交 `request.result` + `attempt(succeeded)` + `sideband(completed)`。
  4. **Phase 3（锁外 `OnComplete` + panic 恢复 + 单次密封）**：以 `surface.WithoutCommitLock(ctx)` 在全部锁外执行 `OnComplete`，配合 `defer recover()` 与 `defer commit.seal()` 确保返回/报错/panic 后永久密封（后续逃逸调用统一返 `409 sideband-sealed`），并在 `OnComplete` 失败或 panic 时将 `sideband:<cid>:<runId>` 结算为 `failed`（不破坏已落盘的 `request.result` 与 `attempt(succeeded)`）。
- **受控 CAS 写回句柄（`SidebandCommit`）**：
  - `RecordEvent(spec)`：严格校验 9 类持久化 `records.PersistentRuntimeEventKinds` 白名单（拒绝未知与 3 类瞬态名返 `400 invalid-input`），拒绝对已关闭/关闭中对话写入（`409 conversation-closed`），严格维护 `idle => stagedEvents == []`（`idle` 直接物化至 `conv:<cid>:msg:<next>` 并在 `IsPointReadyWithOverlayLocked` 满足时发安全点；`active`/`paused` 追加至 `stagedEvents` 对后续快照立即可见）。
  - `CommitCompactionView(view)`：校验分支连续性、单调 `CoveredThroughSeq` 与非关闭态，原子写入 `conv:<cid>:compaction:<viewId>` 与 `conversation:<cid>.activeCompactionViewId`，无锁保留并发新增尾部消息，过期候选静默丢弃。
  - `SetConversationMeta(patch)`：对 `conversation:<cid>.metadata` 执行 `<= 16_384 B` 顶层 Merge-Patch（顶层 `null` 删键、嵌套 `null` 保留、空对象省略），拒绝对关闭中/已关闭对话写入。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [sideband.go](sideband.go) | `SidebandOptions`、`ProbeOptions`、`SnapshotView`、`SidebandOutput`、`SidebandResult`、`SidebandCommit`（`RecordEvent` / `CommitCompactionView` / `SetConversationMeta`）、`RunSideband` 三阶段执行引擎、`RunProbe` 只读便捷入口、`ComputeRetryDelayMS`、`BuildAttemptRetryEvent` 与 `sidebandCancelGuard` |
| [sideband_test.go](sideband_test.go) | 覆盖 `inherit` vs `disabled` 双模式与零孤立推理块、先落盘后锁外执行 `OnComplete` 与 `409 sideband-sealed` / panic 恢复、`RecordEvent` 9 持久/3 瞬态白名单与 `idle`/`active`/`paused`/`closed` 语义、`CommitCompactionView` 并发尾保留与过期丢弃、`SetConversationMeta` 16 KiB 边界、`AbortIfOverBudget` 零调用零写盘、步内重试（部分用量 + `attempt_retry` 顺序 + 凭据轮换 + 睡眠取消零幽灵 `attempt:2`）、`InFlightSidebands` 计数器与 `RunProbe` / `bindingFallback` 单元测试 |
