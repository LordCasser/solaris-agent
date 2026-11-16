# Tasks

- [x] `transport_diagnostics`：默认 stderr 一行；模块内 seam 可替换，`None` 恢复 stderr；脏来源丢弃；异常类名与 `error.to_string()` 不入事件；写失败与 sink panic 被吞。单行 JSON ≤256B。
- [x] `chat_completions.rs` 七类来源各一条：发送异常（含客户端构建失败）、真实 HTTP 5xx、SSE 词表、SSE 内嵌 5xx、非 SSE 词表、非 SSE 内嵌 5xx、读流异常（块读取、帧 UTF-8、残留 UTF-8）。内嵌数值状态不记成 HTTP 状态。丢弃在途发送不记；`context-overflow` 的 5xx 不记。
- [x] crate 根不导出 `install_transport_diagnostics` / `TransportDiagnostic`。stderr 默认输出。
- [x] `tests/transport_diagnostics.rs` 覆盖默认 stderr 的七路注入、泄漏、Journal/终态不改、5xx 被收成 `context-overflow` 时不记。seam 替换、panic 与脏来源在 `llm/transport_diagnostics.rs` 的模块测试（seam 是 `pub(crate)`）。
- [x] `llm/README.md` 与本 change 按上述行为同步。不改 attempt 形状，不落 Journal。
