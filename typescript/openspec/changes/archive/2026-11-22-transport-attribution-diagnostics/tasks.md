# Tasks

- [x] `transportDiagnostics`：默认 stderr 一行；模块内 seam 可替换，`null` 恢复 stderr；脏来源丢弃；`Error.name` 不入事件；写失败与 sink 抛错被吞。
- [x] `protocol.ts` 七类来源各一条：发送异常、真实 HTTP 5xx、SSE 词表、SSE 内嵌 5xx、非 SSE 词表、非 SSE 内嵌 5xx、读流异常。内嵌数值状态不记成 HTTP 状态。取消与 deadline 不记；`context-overflow` 的 5xx 不记。
- [x] 包根不导出 `installTransportDiagnostics` / `TransportDiagnostic`。stderr 默认输出；三语言镜像另排。
- [x] `test/transport-diagnostics.test.ts` 覆盖七路注入、泄漏、stderr/替换/抛错、deadline 与「仅阶段可见，无身份关联」。`failure-diagnostics` 与协议/attempt 相邻组保持通过。
- [x] `llm/README.md` 与语言 spec 按上述行为同步。不改 attempt 形状，不落 Journal。
