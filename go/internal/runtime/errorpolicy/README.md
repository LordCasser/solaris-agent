# `internal/runtime/errorpolicy` (`package errorpolicy`) — L4.0 统一模型错误处理策略与裁决层

本包位于 Solaris Go SDK 6 层无环 DAG 的 **L4.0**（`internal/runtime/errorpolicy`，`subRank = 0`），向下仅依赖 Go 1.24 标准库、L0（[errors/](../../errors/README.md)、[util/](../../util/README.md)）与 L1（[definitions/](../../definitions/README.md)），为 L4 `host` / `sideband` / `execution`、L5 `server` 与根门面 `solarisagent` 提供统一的纯运行态模型错误处理策略契约与单一裁决入口（遵循 `async-execution-engine@1.1.0` 与 `session-service@1.3.0`）。

## 职责边界

- **类型化枚举与值构造器**：定义 `ModelErrorPolicyMode`（`Default`/`Custom`）、`ModelErrorAction`（`Default`/`Retry`/`CompactAndRetry`/`Fail`）、4 采样用途 `ModelErrorPurpose`（`Turn`/`Sideband`/`Probe`/`Compaction`，已移除 `Recall`）与 `ModelProtocol`（`ChatCompletions`/`OpenAIResponses`/`AnthropicMessages`），以及值构造器 `DefaultErrorDecision`、`RetryErrorDecision`、`CompactAndRetryErrorDecision`、`FailErrorDecision` 和流式延迟配置 `WithDelayMS(int64)` / `WithDelay(time.Duration)`（负亚毫秒如 `-500us` 保留 `-1ms` 以便运行期 fail-closed 拦截）。
- **零屏障只读错误快照（`ModelErrorSnapshot`）**：深拷贝未经 `PublicDiagnostics` 裁剪的完整 `Details` 与正交 `Raw *errors.UpstreamRawError`（保留 `Message`、基于内置 4 码表的 `Retryable` 与 `RetryAfterMS`），并提供 nil-safe 访问器 `UpstreamType()`、`UpstreamCode()`、`UpstreamMessage()`、`HTTPStatus()`（按 `Details["status"] -> Details["transport"]["status"] -> Raw.HTTPStatus` 优先提取）、`TransportSource()` 与 `InvalidStreamReason()`。
- **装配期校验与零开销快路径**：`ValidateModelErrorPolicy` 同步校验 `AgentServerOptions.ModelErrorPolicy`（`nil` 或零值归一为 `Default`；空 `Mode` + 非空 `CustomFn` 归一为 `Custom`；其余冲突组合返回 `400 invalid-server-config { field: "modelErrorPolicy" }`）；默认模式经 `IsDefault()` 快路径零分配跳过上下文深拷贝与回调。
- **单一裁决入口与不可绕过硬安全边界（`Evaluate`）**：计算 `DefaultModelErrorDecision` 与等幅抖动退避 `ComputeRetryDelayMS`；在调用方锁外以 `defer recover()` 隔离自定义 `ModelErrorPolicyFn` 回调（panic 或返回非 `nil` Go `error` 统一 fail-closed 为 `400 invalid-model-error-policy { reason: "callback-threw" }`；非法 `Action`、非 `Retry` 携带 `DelayMS` 或负 `DelayMS` 返回 `400 invalid-model-error-policy { reason: "invalid-decision" }`）；复复用 `DefaultDecision.DelayMS` 不重掷抖动，合法自定义 `DelayMS` 钳位至 `retryPolicy.MaxDelayMS`，并严格强制 `maxAttempts`、`retryOnMidStream`、`maxTurnModelCalls`、`turnDurationMs` 与 `compact_and_retry` 四重前提硬上限。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [errorpolicy.go](errorpolicy.go) | `ModelErrorPolicyMode`、`ModelErrorAction`、`ModelErrorPurpose`、`ModelProtocol`、`DefaultModelErrorDecision`、`ModelErrorDecision`（含 `WithDelayMS`/`WithDelay`）、`ModelErrorSnapshot`（含 6 个 nil-safe 访问器）、`ModelErrorContext`、`ModelErrorPolicyFn`、`ModelErrorPolicy`、`ValidateModelErrorPolicy`、`IsBuiltinRetryable`、`ComputeRetryDelayMS`、`BuildModelErrorSnapshot` 与统一裁决入口 `Evaluate` |
| [errorpolicy_test.go](errorpolicy_test.go) | 装配期校验、负亚毫秒 `WithDelay` 拒绝、快照深拷贝隔离与 `HTTPStatus` 优先级、`DefaultDecision.DelayMS` 复用、延迟钳位、panic/error/非法决策 fail-closed 及全部硬安全上限单元测试 |
