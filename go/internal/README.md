# `internal/` — Solaris Go SDK 严格 6 层内部实现根

本目录由 Go 编译器强制禁止外部模块导入，按严格 6 层无环 DAG 组织全部内部实现，并由 [dag_test.go](dag_test.go) 在每次 `go test ./...` 中自动解析全部源码 AST 守卫依赖边界。

## 分层索引

| 层级 | 包目录 | 职责摘要 |
| --- | --- | --- |
| L0 | [errors/](errors/README.md) | 仅标准库：`*ServiceError`、`*ModelError`、`UpstreamRawError`、封闭模型错误表与有界诊断清洗器（`PublicDiagnostics`） |
| L0 | [util/](util/README.md) | 规范 JSON、严格安全整数、可注入时钟、跨语言标识符与 UTF-8/Base64 辅助 |
| L1 | [definitions/](definitions/README.md) | 零 I/O 声明式契约：`Override[T]`、常量表、Provider/Profile/Tool/MCP/Skill 校验 |
| L1 | [records/](records/README.md) | 零 I/O Schema v8 正交记录契约（含统一 `CompactionViewRecord`、取消轮次受限流式部分输出 `PartialOutputBuffer`/`TurnPartialOutput`）、时间线索引与 `usage-statistics@1.0.0` 聚合 |
| L4 | [runtime/](runtime/README.md) | 运行时执行栈（含统一模型错误策略 [runtime/errorpolicy/](runtime/errorpolicy/README.md) 与编译期内嵌提示词 [runtime/prompts/](runtime/prompts/README.md)） |

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [dag_test.go](dag_test.go) | 基于 `go/parser` 的自动化 6 层、层内偏序、L1 零 I/O、L3 零 `storage`/`llm` 与 `go/mcp` 零 `internal/` 导入守卫测试 |
