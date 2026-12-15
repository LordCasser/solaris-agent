## 1. 共同契约与受控验收基线

- [x] 1.1 依据 [model-catalog 增量](specs/model-catalog/spec.md)、[async-execution-engine 增量](specs/async-execution-engine/spec.md) 与 [session-service 增量](specs/session-service/spec.md) 整理跨语言共享受控测试矩阵，覆盖：
  - Layer 1 `provider_protocol_error` 三个结构化字段（`type`/`error_type`/字符串 `code`）、扁平信封、优先级冲突（`api_error`、嵌入状态码 `401`）、仅消息文本排除、畸形 SSE JSON、缺终止 EOF 及 HTTP 200 非 SSE 对照；
  - Layer 1b `ModelError.raw`（`UpstreamRawError`）零屏障直传：厂商私有 JSON 字段（`metadata`/`detail` 数组）、HTML 502 页、畸形 SSE 帧正文、2xx 非 SSE 正文、请求追踪头（`x-request-id` 等）、网络/流读 `cause`（剔除 URL 代理凭据）及 HTTP 407 零读体；
  - Layer 2 `modelErrorPolicy` 装配校验（零磁盘/锁/MCP/SkillLoader 副作用）、`implementationHash` v7 零漂移、未裁剪 `details` + `raw` + `message` 直传、五类用途（`turn`/`sideband`/`probe`/`compaction`/`recall`）、四类决策（`default`/`retry` 含 `delayMs` 钳位/`compact_and_retry`/`fail`）、五项不可绕过硬边界（`maxAttempts`/`retryOnMidStream`/`maxTurnModelCalls`/`turnDurationMs`/停止抢占优先级）、三类回调异常 fail-closed（`callback-threw`/`async-callback`/`invalid-decision`）以及诊断诚实性与封闭枚举零漂移。
- [x] 1.2 确认 `proposal.md` 中记录的 `1.x` 兼容性评估（含 `provider_protocol_error` 准确度修正与 TypeScript `AttemptRetryWatchEvent.code: string` 窄幅放宽）获维护者确认。

## 2. TypeScript 原生实现与验证

- [x] 2.1 Layer 1：在 `typescript/src/llm/wire.ts`（`streamError` 未知 `model-error` 兜底前）识别精确结构化 `provider_protocol_error` -> `transport`（`sse-error-token` + 有界 `upstream`）；扩展 `typescript/test/stream-error-frame.test.ts` 与端到端重试/恢复/失败/停止验收。
- [x] 2.2 Layer 2：新增 `typescript/src/runtime/modelErrorPolicy.ts`（类型、装配校验、`defaultDecision` 计算、同步锁外安全调用与 fail-closed 校验），更新 `typescript/src/runtime/modelRetry.ts`（`AttemptRetryWatchEvent.code: string`）、`typescript/src/runtime/execution/sampling.ts`、`typescript/src/runtime/sideband.ts`、`typescript/src/runtime/execution/builtins.ts`（`recall`）、`typescript/src/server/agentServer.ts`、`typescript/src/session/` 与 `typescript/src/index.ts`。
- [x] 2.3 新增 TypeScript 端到端对抗测试 `typescript/test/v1-4-0-unified-model-error-handling.test.ts`，更新 `typescript/scripts/check-package.mjs` 公开导出消费校验，并运行 `cd typescript && PATH=/opt/homebrew/bin:$PATH npm test` 与包外消费验证。

## 3. Python 原生实现与验证

- [x] 3.1 Layer 1：在 `python/src/solaris_agent/llm/wire.py`（`stream_error` 未知 `model-error` 兜底前）识别精确结构化 `provider_protocol_error` -> `transport`（`sse-error-token` + 有界 `upstream`）；扩展 `python/tests/test_v1_1_0_upstream_error_diagnostics.py` 与流错误恢复验收。
- [x] 3.2 Layer 2：新增 `python/src/solaris_agent/runtime/model_error_policy.py`（冻结 `@dataclass(frozen=True, slots=True)` 领域对象与 `snake_case` 属性、`MappingProxyType` 递归只读 `details` 与快捷 `@property` 访问器、`ModelErrorDecision` 类方法构造及字典兼容、装配期拒绝 `async def`、运行期拦截 awaitable 并关闭协程、fail-closed 校验），接入 `sampling.py`、`sideband.py`（含 `probe`/`compaction`/`recall`）、`agent_server.py`、`session.py` 与 `__init__.py` 公开导出。
- [x] 3.3 新增 Python 端到端对抗测试 `python/tests/test_v1_4_0_unified_model_error_handling.py`，运行 `cd python && .venv/bin/python -m pytest -q tests` 与 wheel/sdist 包外消费验证。

## 4. Rust 原生实现与验证

- [x] 4.1 Layer 1：在 `rust/src/llm/wire.rs`（`classify_stream_error_object` 未知 `model-error` 兜底前）识别精确结构化 `provider_protocol_error` -> `transport`（`sse-error-token` + 有界 `upstream`）；扩展 `rust/src/llm/transport_diagnostics.rs` 与集成测试。
- [x] 4.2 Layer 2：新增 `rust/src/runtime/model_error_policy.rs`（`ModelErrorPurpose`、`ModelProtocol`、`ModelErrorPolicy`、`ModelErrorDecision`［`Copy` + `const fn` + `retry_after(Duration)`］、`DefaultModelErrorDecision`、`ModelErrorContext`、`ModelErrorSnapshot`［含零分配借用访问器］与 `catch_unwind` 隔离），接入 `sampling.rs`、`sideband.rs`、`server/options.rs`、`server/agent_server.rs`、`session/` 与 `lib.rs` 公开导出（保持全部异步 Future 满足 `Send`）。
- [x] 4.3 新增 Rust 端到端对抗测试 `rust/tests/v1_4_0_unified_model_error_handling.rs`，运行 `cd rust && cargo test`（含 `--features mcp`）与包外消费验证，验证结束后清理 `rust/target/`（保留 `Cargo.lock`）。

## 5. Go 原生实现与验证

- [x] 5.1 Layer 1：在 `go/internal/llm/wire/wire.go`（`classifyStreamErrorObject` 未知 `model-error` 兜底前）识别精确结构化 `provider_protocol_error` -> `transport`（`sse-error-token` + 有界 `upstream`）；扩展 `go/internal/llm/wire/http_sse_test.go`。
- [x] 5.2 Layer 2：新增 `go/internal/runtime/errorpolicy/`（类型化字符串常量、`ModelErrorPolicyFn` 显式 `(Decision, error)` 返回、流式值构造器含 `WithDelay(time.Duration)`/`WithDelayMS(int64)`、`ModelErrorSnapshot` nil-safe 访问器、`ValidateModelErrorPolicy`、`defer recover()` 隔离与 fail-closed 校验），接入 `go/internal/runtime/execution/sampling.go`、`go/internal/runtime/sideband/sideband.go`、`go/internal/server/`、`go/server.go` 与 `go/definitions.go` 根包公开导出（保持核心模块零 MCP 依赖）。
- [x] 5.3 新增 Go 端到端对抗测试 `go/v1_4_0_unified_model_error_handling_test.go` 与 `go/export_audit_test.go` 断言，运行 `cd go && GOWORK=off GOTOOLCHAIN=local go test -race -count=1 ./...`、`cd go && GOTOOLCHAIN=local go test -race -count=1 ./mcp/...` 与 `python3 go/scripts/check-package.py --mcp`。

## 6. 文档分层同步、版本对齐与归档

- [x] 6.1 同步三层文档：受影响的各代码模块叶目录 `README.md`、四语言 `README.md`/`docs/`/`openspec/specs/`、根 `openspec/specs/{model-catalog,async-execution-engine,session-service}/spec.md` 与 `docs/implementation-matrix.md`。
- [x] 6.2 将四语言版本清单与锁文件、根 `README.md` / `README.zh-CN.md` 版本与 Schema 映射表同步更新至 **`1.4.0`**（`model-catalog@1.2.0`、`async-execution-engine@1.1.0`、`session-service@1.3.0`），通过 `python3 scripts/check-release.py` 校验。
- [x] 6.3 独立对抗性架构评审（核查跨语言一致性、锁边界、安全不变量与 1.x 兼容性），分别记录受控测试与真实联调结果，执行 `openspec validate --all --strict --no-interactive` 并归档本 change。
