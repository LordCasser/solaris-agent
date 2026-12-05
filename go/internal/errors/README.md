# `internal/errors` — 统一错误契约与无散文诊断白名单（L0）

本包位于 Solaris Go SDK 6 层 DAG 的 **L0**（仅依赖 Go 标准库，零外部依赖、零内部包导入），定义全 SDK 共享的错误类型、封闭模型失败分类表与按错误码键控的无散文公开诊断白名单。

## 职责边界

- 定义公开可观察错误类型 `*ServiceError` 与 `*ModelError`（含 `Unwrap()` 因果链、HTTP 中性状态码映射与 `IsCode`/`AsServiceError`/`AsModelError` 断言原语）。
- 维护封闭模型失败分类表（4 项 `RetryableModelCodes`、11 项 `NonRetryableModelCodes`、`ModelRetryable` 查表函数）、7 项 `TransportSources`（含 3 项 `StatusSources`）与 16 项 `InvalidStreamReasons`。
- 提供 `PublicDiagnostics(code, details)` 无散文诊断白名单清洗器，严格拦截上游散文（含 `upstream.message`）、未知键、跨码字段和超界数值。
- 不包含任何 I/O、日志写入或重试调度策略。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [errors.go](errors.go) | `*ServiceError`、`*ModelError`、`NewService`、`NewModel`、`AsServiceError`、`AsModelError`、`IsCode` |
| [diagnostics.go](diagnostics.go) | 封闭模型失败分类常量表、`ModelRetryable`、`InvalidStreamError`、`IsSafeASCIIToken`、`PublicDiagnostics` |
| [errors_test.go](errors_test.go) | 错误链包装、状态码映射、15 码重试表与 `PublicDiagnostics` 白名单单元测试 |
