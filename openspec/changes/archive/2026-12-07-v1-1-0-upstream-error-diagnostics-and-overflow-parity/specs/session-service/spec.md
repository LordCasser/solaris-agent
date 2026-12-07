## ADDED Requirements

### Requirement: 上游错误详情的受控持久化与有界透传

在 `session-service@1.1.0` 中，`publicDiagnostics(code, details)` SHALL 在保留既有全部结构化定位字段的前提下，新增放行有界上游诊断对象 `upstream.{type?, code?, message?}`（`message` 去除首尾空白并按安全 UTF-8 码点边界截断至 `<= 4096` 字节，不做 SDK 侧自作主张的脱敏改写）与 HTTP `status?`，覆盖 `invalid-request`、`model-auth`、`context-overflow`、`model-error`、`rate-limit`、`transport` 与 2xx 非 SSE `invalid-stream`，并一致持久化于 `attempt.error.details`、`turn.error.details` 及透传至 `WatchStream`（`attempt_retry` / `turn_failed`）、`Session.turns()` 与 `SessionInspector.turns()`。HTTP 407 代理快返维持零详情，SSE 16 枚举 `invalid-stream` 维持互斥 `{ reason }`，`retryable` 仍严格仅按错误码派生。

#### Scenario: 上游 HTTP 400 与 SSE 错误帧有界 upstream.message 持久化并在 Watch 与 turns 中一致可见
- **WHEN** 上游 HTTP 400 返回 `{"error":{"type":"invalid_request_error","code":"invalid_schema","message":"Invalid schema for function foo"}}` 或 SSE 错误帧返回超长 `error.message`
- **THEN** 落盘的 `attempt.error.details`、`turn.error.details`、实时 `WatchStream`（`turn_failed`）与冷重开后的 `turns()` 一致保留 `{ status: 400, upstream: { type: "invalid_request_error", code: "invalid_schema", message: "Invalid schema for function foo" } }` 及按 UTF-8 码点边界截断至 `<= 4096` 字节的原样 `upstream.message`
