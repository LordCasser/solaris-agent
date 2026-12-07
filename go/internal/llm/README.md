# `internal/llm` — L2 多协议流式路由、单次尝试看门狗与协议感知 Token 估算（Layer 2, subRank 4）

本目录位于 Go 原生 SDK L2 模型协议层顶层（`subRank = 4`），聚合六个严格分层的内部子包，向下仅依赖标准库、L0 `internal/errors`/`internal/util` 与 L1 `internal/definitions`，绝不反向依赖 `internal/storage`、`internal/surface`、`internal/runtime/*` 或 L5。

## 内部无环拓扑

```text
internal/llm/projection (subRank 0)
        │
        ▼
internal/llm/wire (subRank 1)
        │
        ├──────────────────┬──────────────────┐
        ▼                  ▼                  ▼
internal/llm/chat  internal/llm/responses  internal/llm/anthropic  (subRank 2，三者零横向依赖)
        └──────────────────┴──────────────────┘
                           │
                           ▼
              internal/llm/estimate (subRank 3)
                           │
                           ▼
                 internal/llm (subRank 4)
```

## 子包索引

- [projection/](projection/README.md) — L2 共享出站投影纯函数（Layer 7 剥离、事件渲染、活图片校验、助手文本提取、三参同源门控、工具 ID 映射、工具入参清洗）
- [wire/](wire/README.md) — 共享线层类型、纯增量 SSE 解析器、五维用量归一化、有界上游诊断与 `Retry-After`、HTTP(S) 代理与 `no_proxy`、错误信封分类与通用 SSE 驱动
- [chat/](chat/README.md) — OpenAI 兼容 Chat Completions 流式适配器
- [responses/](responses/README.md) — 无状态 OpenAI Responses（`store: false`）流式适配器
- [anthropic/](anthropic/README.md) — Anthropic Messages（缓存断点、Extended Thinking、总输入用量）流式适配器
- [estimate/](estimate/README.md) — 统一活图片剥离与协议感知静态输入 Token 估算器

## 职责边界

- **多协议路由器（`default_protocol.go`）**：`DefaultProtocol`（`NewDefaultProtocol` / `NewDefaultProtocolWithProxy`）通过 `definitions.ResolveEffectiveProvider` 解析有效 Provider 与能力条目，直接调用时经 `wire.UniqueWireModel` 拒绝共享 `wireModelId` 歧义（`400 invalid-model`），并发安全（直连客户端通过 `sync.Once` 懒初始化，代理配置在构造时急切校验并拒绝 `ProxyNone`/`ProxyEnv`/空模式下的非零 `Custom` 字段）。
- **单次尝试执行与看门狗（`attempt.go`）**：`RunModelAttempt` 在单次流上通过可重置代数看门狗（`wire.WithIdleReset`，流式工具参数分片与 SSE 保活注释续期且自定义 `Protocol` 同样受保护）执行连接与帧间 `StreamIdleTimeoutMS` 看门狗（父 `ctx.Err()` 严格优先于空闲超时，空闲超时触发时仅保留 `Code == "stream-idle-timeout"` 的 `ModelError`）、语义输出字节上限、`EventDone` 与 `Blocks` 严格校验，并在中途失败、超时或上下文取消时在 `AttemptOutcome` 中保留已观测的局部五维 `Usage` 与 `FinalFields`；默认零 `stderr` 写入。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [default_protocol.go](default_protocol.go) | `DefaultProtocol`（`NewDefaultProtocol`、`NewDefaultProtocolWithProxy`、`Stream`）与 `EstimateInputTokens` 入口 |
| [attempt.go](attempt.go) | `PartialUsage`、`AttemptOutcome`、`IsRetryableModelError`、`ValidateResultBlock` 与 `RunModelAttempt` |
| [llm_test.go](llm_test.go) | 覆盖全部 6 个子包与根包的真实 `httptest.NewServer` 端到端及对抗性单测套件 |
| [partition_d_regressions_test.go](partition_d_regressions_test.go) | 覆盖 L2 流式事件排空、抢占优先级、可估算卸载图片、Anthropic 思考块顺序与用量、Responses 工具槽位对齐、UTF-8 字节截断、代理校验与 `ResponseFormat` 的回归测试套件 |
