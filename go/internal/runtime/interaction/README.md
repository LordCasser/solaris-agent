# `internal/runtime/interaction` — L4.2 持久化 HITL 人机交互与工具审批通道

本包位于 Solaris Go SDK 6 层无环 DAG 的 **L4.2**（`internal/runtime/interaction`，`subRank = 2`），仅依赖标准库、L0（[errors/](../../errors/README.md)、[util/](../../util/README.md)）、L1（[definitions/](../../definitions/README.md)、[records/](../../records/README.md)）、L2（[storage/](../../storage/README.md)）、L3（[surface/](../../surface/README.md)）、L4.0（[scheduler/](../scheduler/README.md)、[tools/](../tools/README.md)）及 L4.1（[host/](../host/README.md)），**严格零导入 `context`/`sideband`/`collaboration`/`execution` 或 L5（`observation`/`session`/`server`）**（由 [dag_test.go](../../dag_test.go) 自动守卫）。

## 职责边界

- **传输无关持久化非破坏性待回复通道（`channel.go`）**：基于 `host.SessionCore` 持久管理分支作用域 `interaction:<id>` 记录，挂载 `SessionState.InteractionNotifyHook` 实现任意提交变更的自动唤醒与无锁 `onInteraction` 分发（独立 goroutine + `surface.WithoutCommitLock` + `defer recover()`）。提供 `OpenPending`（强制有限 `expiresAt`、`409 conversation-closed` 关闭屏障校验与 `sync.WaitGroup` 追踪的有界超时器）、纯只读深拷贝 `ListPending` / `ListAll` / `Get`（`404 interaction-not-found`）、严格校验 + 规范 JSON 幂等重放 + `409 interaction-already-settled` 冲突拒绝的 `Resolve`、维护并发竞态不变量的 `CancelOne`（若已被 `Resolve`/`expired` 结案则原样返回权威已结案记录，永不覆写人类回复）、零槽位关闭重建等待 `AwaitResolution`、批量超时收口 `ExpireOverdue` / `ArmPendingTimers`、有界环形队列 + 可重放（`ReplayPending`）+ Go 1.24 `Next(ctx)` / `Events(ctx) iter.Seq2[records.InteractionRecord, error]` / 幂等 `Close()` 的 `InteractionSubscription`，以及供 `Terminate`/`Cancel`/`postToInbox`/`conversation_delegate`/`SIGTTIN` 冻表使用的持锁零 `pread` 辅助 `CancelByConversationsLocked`、`BuildRecoveryExpiryChangesLocked`、`HasPendingForConversationLocked` 与 `HasPendingAskUserLocked`。
- **内置 `ask_user` 参数校验与回执格式化（`ask_user.go`）**：校验 `question`、字符串或 `{ id, label, description? }` 选项、`multiSelect`、`allowFreeText`、`context`、`timeoutMs` 与 JSON Schema `responseSchema`（违规返 `400 invalid-arguments`），并将已结案的 `ask_user` 记录投影为结构化 JSON 回答、默认优雅超时提示（`return_timeout_notice`）或 `408 ask-user-timed-out` 失败回执（`fail_tool`）。
- **工具权限审批门控与默认拒绝收口（`approval.go`）**：按 `Tool > Profile > Never` 优先级评估静态策略（`never`/`always`/`auto`）或动态 `DynamicApprovalFn`（剥离 `surface.WithoutCommitLock`、深拷贝隔离参数与元数据、内建 `defer recover()` 对 panic/异常/非法裁决一律 Fail-Closed 拒绝），并将审批结果格式化为放行、`403 approval-denied` 或 `408 approval-timed-out` 有界错误回执。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [channel.go](channel.go) | `InteractionChannel`、`InteractionSubscription`、`OpenInteractionRequest`、`PendingFilter`、`SubscribeOptions`、`NewInteractionChannel`、`OpenPending`、`AwaitResolution`、`ListPending`、`ListAll`、`Get`、`Resolve`、`CancelOne`、`ExpireOverdue`、`ArmPendingTimers`、`Subscribe`、`Close` 及锁内辅助 `CancelByConversationsLocked`、`BuildRecoveryExpiryChangesLocked`、`HasPendingForConversationLocked`、`HasPendingAskUserLocked` |
| [ask_user.go](ask_user.go) | `AskUserToolName`、`AskUserOption`、`AskUserArguments`、`AskUserOutcome`、`ParseAskUserArguments`、`AskUserTimeoutReceipt`、`AskUserFailTimeoutReceipt` 与 `FormatAskUserOutcome` |
| [approval.go](approval.go) | `ApprovalOutcome`、`EvaluateToolApproval`、`ApprovalDeniedReceipt`、`ApprovalTimeoutReceipt` 与 `FormatApprovalOutcome` |
| [interaction_test.go](interaction_test.go) | 覆盖非破坏性队列与幂等/`409` 冲突、`onInteraction` 无锁同步回复与 panic 隔离、`Resolve` vs `CancelOne` `-race` 并发竞态不变量、`CancelByConversationsLocked` 同批原子提交自动唤醒、可注入 `util.Clock` 确定性超时降级、`Subscribe` 重放/环形缓冲/`Events(ctx)` 迭代器与零 goroutine 泄漏、`ParseAskUserArguments` 及 `EvaluateToolApproval` 静态/动态/panic 恢复的全部单元测试 |
