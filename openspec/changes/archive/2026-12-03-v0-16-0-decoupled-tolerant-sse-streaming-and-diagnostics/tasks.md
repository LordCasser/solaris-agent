## 1. OpenSpec 设计与架构评审
- [x] 1.1 起草 `proposal.md`、`design.md`、`specs/model-catalog/spec.md`、`specs/session-service/spec.md` 与 `tasks.md`
- [x] 1.2 通过 `openspec validate` 校验与独立 `software-architect` 设计评审，确认零 P0/P1 架构问题

## 2. TypeScript 实现与验收（`0.16.0`）
- [x] 2.1 升级 `typescript/package.json` 版本至 `0.16.0`
- [x] 2.2 在 L1 `errors/modelError.ts` 定义 `INVALID_STREAM_REASONS` / `InvalidStreamReason` / `ModelErrorDetails.reason`；实现解耦 L2 模块 `transportDiagnostics.ts`（含迁移 `publicDiagnostics`、`parseRetryAfterMs`、`MAX_RETRY_AFTER_MS`）、纯 `sse.ts`、`usage.ts`、`wire.ts`
- [x] 2.3 重构三协议纯解码器与薄流入口（`protocol.ts`、`openaiResponses.ts`、`anthropicMessages.ts`，消除协议间横向耦合，所有解码器延迟至 EOF 发射 `result`），并补齐 `attempt.ts` 与 `runtime/execution/turnDriver.ts` 的 `invalid-stream` `reason`
- [x] 2.4 更新 `stream-delta-shape.test.ts` 与 `v0-13-0` 白名单测试，新增 `v0-16-0-tolerant-sse-streaming-and-diagnostics.test.ts` 全量单测与真实 HTTP/SSE 集成测试，并同步 `typescript/README.md`、`typescript/src/README.md`、`typescript/src/errors/README.md`、`typescript/src/llm/README.md`、`typescript/test/README.md` 与 `typescript/scripts/check-package.mjs`
- [x] 2.5 运行 `cd typescript && PATH=/opt/homebrew/bin:$PATH npm test`（`437/437`）与 `npm run test:package` 全绿

## 3. Python 实现与验收（`0.16.0`）
- [x] 3.1 升级 `python/pyproject.toml`、`python/src/solaris_agent/__init__.py`、`python/uv.lock` 版本至 `0.16.0`
- [x] 3.2 实现解耦 L2 模块：`transport_diagnostics.py`、`sse.py`、`usage.py`、`wire.py`
- [x] 3.3 重构三协议纯解码器与薄流入口（`chat_completions.py`、`openai_responses.py`、`anthropic_messages.py`，消除协议间横向耦合）并补齐 `attempt.py` `invalid-stream` `reason`
- [x] 3.4 更新 `test_v0_13_0_model_retry_and_transport_diagnostics.py` 白名单测试，新增 `test_v0_16_0_tolerant_sse_streaming_and_diagnostics.py` 全量单测与真实 HTTP/SSE 集成测试，并同步 `python/README.md`、`python/src/solaris_agent/llm/README.md` 与 `python/tests/README.md`
- [x] 3.5 运行 `cd python && .venv/bin/python -m pytest -q tests`（`318 passed, 249 subtests passed`）全绿

## 4. Rust 实现与验收（`0.16.0`）
- [x] 4.1 升级 `rust/Cargo.toml` 与 `rust/Cargo.lock` 版本至 `0.16.0`
- [x] 4.2 实现解耦 L2 模块（零 `unsafe`）：`transport_diagnostics.rs`、`sse.rs`、`usage.rs`、`wire.rs` 并在 `llm.rs` 注册
- [x] 4.3 重构三协议纯解码器与薄流入口（`chat_completions.rs`、`openai_responses.rs`、`anthropic_messages.rs`，消除协议间横向耦合）并补齐 `attempt.rs` `invalid-stream` `reason`
- [x] 4.4 更新 `chat_completions/tests.rs` 与 `transport_diagnostics.rs` 白名单测试，新增 `rust/tests/v0_16_0_tolerant_sse_streaming_and_diagnostics.rs` 全量单测与真实 HTTP/SSE 集成测试，并同步 `rust/README.md`、`rust/src/README.md`、`rust/src/llm/README.md`、`rust/src/llm/chat_completions/README.md` 与 `rust/tests/README.md`
- [x] 4.5 运行 `cd rust && cargo test`（`364 passed, 0 failed, 0 warnings`）全绿且确认 `rust/src/llm/` 零非注释 `unsafe`

## 5. 独立审查、归档与发布门禁
- [x] 5.1 三语言独立 `software-architect` 代码审查均达 0 P0 / 0 P1 / 0 P2
- [x] 5.2 归档 change 至 `openspec/changes/archive/`，同步 `openspec/specs/{model-catalog,session-service}/spec.md`、`README.md`、`CHANGELOG.md`、`docs/implementation-matrix.md`、`docs/release.md`
- [x] 5.3 执行三语言最终全量测试门禁并清理 `rust/target/`（保留 `rust/Cargo.lock`）
