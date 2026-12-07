# `internal/errors` — 统一错误契约与有界诊断白名单（L0）

本包位于 Solaris Go SDK 6 层 DAG 的 **L0**（仅依赖 Go 标准库，零外部依赖、零内部包导入），定义全 SDK 共享的错误类型、封闭模型失败分类表与按错误码键控的有界公开诊断白名单（`session-service@1.1.0`）。

## 职责边界

- 定义公开可观察错误类型 `*ServiceError` 与 `*ModelError`（含 `Unwrap()` 因果链、HTTP 中性状态码映射与 `IsCode`/`AsServiceError`/`AsModelError` 断言原语）。
- 维护封闭模型失败分类表（4 项 `RetryableModelCodes`、11 项 `NonRetryableModelCodes`、`ModelRetryable` 查表函数）、7 项 `TransportSources`（含 3 项 `StatusSources`）与 16 项 `InvalidStreamReasons`。
- 提供 `MaxUpstreamMessageBytes = 4096`、`TruncateUpstreamMessage`（去首尾空白、按安全 UTF-8 码点边界截断至 `<= 4096` UTF-8 字节、零 SDK 侧脱敏改写）与 `PublicDiagnostics(code, details)` 按错误码白名单清洗器：放行各错误码合法的 `status` 与受控 `upstream.{type, code, message}`，严格剥离未知键、跨码字段和超界数值，并维持 `invalid-stream` 的 `{status, code?, upstream?}` 与 `{reason}` 互斥语义。
- 不包含任何 I/O、日志写入或重试调度策略。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [errors.go](errors.go) | `*ServiceError`、`*ModelError`、`NewService`、`NewModel`、`AsServiceError`、`AsModelError`、`IsCode` |
| [diagnostics.go](diagnostics.go) | 封闭模型失败分类常量表、`MaxUpstreamMessageBytes`、`ModelRetryable`、`InvalidStreamError`、`IsSafeASCIIToken`、`TruncateUpstreamMessage`、`PublicDiagnostics` |
| [errors_test.go](errors_test.go) | 错误链包装、状态码映射、15 码重试表、UTF-8 码点边界截断与 `PublicDiagnostics` 白名单单元测试 |
