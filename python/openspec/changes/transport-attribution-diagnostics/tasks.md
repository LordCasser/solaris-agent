# Tasks

- [x] `transport_diagnostics`：默认 stderr 一行；模块内 seam 可替换，`None` 恢复 stderr；脏来源丢弃；异常类名不入事件；写失败与 sink 抛错被吞。单行 JSON ≤256B。
- [x] `chat_completions.py` 七类来源各一条：发送异常、真实 HTTP 5xx、SSE 词表、SSE 内嵌 5xx、非 SSE 词表、非 SSE 内嵌 5xx、读流异常。内嵌数值状态不记成 HTTP 状态。取消与 deadline 不记；`context-overflow` 的 5xx 不记。
- [x] 包根与 `llm.__all__` 不导出 `install_transport_diagnostics`。stderr 默认输出。
- [x] `tests/test_transport_diagnostics.py` 覆盖七路注入、泄漏、stderr/替换/抛错、deadline 与「仅阶段可见，无身份关联」。`failure-diagnostics` 与协议/attempt 相邻组保持通过。
- [x] `llm/README.md` 与本 change 按上述行为同步。不改 attempt 形状，不落 Journal。
