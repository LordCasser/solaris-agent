# Change: v0.14.0 — 单逻辑 Provider 多协议模型覆盖（`provider.models[]` 可选 `type`/`auth`/`baseUrl`/`endpoint`/`outputLimitField`）

## Why

在生产级多协议模型网关与路由器场景（单个逻辑 Provider 同时托管 `openai-responses`、`anthropic-messages` 与 `chat-completions` 模型，且不同模型可能使用不同的认证方案 `bearer` vs `x-api-key`、不同网关路径 `baseUrl`/`endpoint`、静态头或 `outputLimitField`）中，当前 `definitions/provider` 仅允许在 Provider 顶层声明单一 `type`/`auth`/`baseUrl`/`endpoint`/`outputLimitField` 并严格拒绝 `models[]` 上的任何额外键。宿主被迫将同一逻辑 Provider 拆成合成 Provider ID（例如 `<gateway>` 与 `<gateway>--openai-responses`）并在外部维护映射表，从而在支持按模型派生的运行时（如 Python/Rust `conversation_spawn({ model })`）因模型按规范 `<provider>/<slug>` 传参而触发 `400 model-not-allowed`，且将合成 ID 泄露至所有三语言持久化的 `activeBinding.model` 与统计维度中。

## What Changes

本次变更为 **`v0.14.0`**（minor），**继续沿用 `SESSION_SCHEMA_VERSION = 6` 与三语言既有派生 `INDEX_VERSION` 不变，零新增第三方依赖，对既有单协议 Provider 的 `model_binding_hash` 与 `implementation_hash` 保持按位完全一致（零 `409`）**，仅升版 1 项共同 Schema（`model-catalog@0.6.0`，其余 11 项维持原版）：

- **`model-catalog@0.6.0`**：
  - 在保持 Provider 顶层 `auth` 与 `baseUrl` XOR `endpoint.url` 作为默认接入配置不变（100% 兼容既有声明与 TS `Provider` 类型）的前提下，允许 `provider.models[]` 中每条模型声明按需覆写以下 5 项可选接入字段：**`type?`**、**`auth?`**、**`baseUrl?`**、**`endpoint?: { url?, query?, headers? }`**、**`outputLimitField?`**（三语言严格拒绝显式 `null`/`None`）；
  - 定义三语言统一且幂等的解析原语 **`resolveEffectiveProvider(provider, entry)`**：
    - 保持逻辑 `provider.id` 不变（同逻辑 Provider 内跨协议切换如 `router/gpt-x` ↔ `router/claude-y` 自动保持 `<providerId>/<modelId>` 异源推理签名隔离），并在返回副本的 `models[]` 中剥离各模型条目的 5 项接入覆写键（保留全部 8 项能力/身份键），确保 `validateProvider(eff)` 恒通过且自定义 `Protocol` 装饰器对 `req.provider` 的运行时改写不会被下游 `DefaultProtocol` 静默覆盖；
    - `type`：`entry.type ?? provider.type ?? 'chat-completions'`；
    - `outputLimitField`：若显式提供 `entry.outputLimitField` 则按有效 `type` 校验；若省略且 `effectiveType === providerType` 则继承 `provider.outputLimitField`；若省略且 `entry.type` 与 `providerType` 不同则自动重置为 `effectiveType` 对应默认字段（严禁把 `chat-completions` 的 `max_completion_tokens` 错带入 `anthropic-messages` / `openai-responses`）；
    - `auth`：整对象替换（`entry.auth ?? provider.auth`）；
    - 地址与网关选项：单层严守 `baseUrl` 与 `endpoint.url` 互斥（`400 invalid-provider-url`）；模型级 `baseUrl` 清除继承的 `endpoint.url`（并保留继承或覆写的 `endpoint.query`/`endpoint.headers`），模型级 `endpoint.url` 清除继承的 `baseUrl`，`endpoint: {}` 合法并完全继承；`endpoint.query` 与 `endpoint.headers` 按子字段替换继承（模型传 `headers: {}` / `query: {}` 可显式清空继承默认值），且仅在解析完有效 `(effectiveAuth, effectiveHeaders)` 后跨层校验 `auth.header` 与 `endpoint.headers` 归属冲突（`400 invalid-endpoint`）；
  - **`model_binding_hash` 零漂移与三语言一致的 `updateSurface` 规范比较**：计算哈希时将上述 5 项覆写键从 `descriptor.entry` 剥离并统一用 `resolveEffectiveProvider` 填充顶层 `type`/`address`/`query`/`headers`/`outputLimitField`/`auth`，既有单协议 Provider 与旧版 v6 会话按位 100% 一致；三语言 `surface/snapshot` 统一规范化 Provider 及模型级覆写中的 `endpoint.headers` 键名与 `auth.header` 大小写，保证 `updateSurface.changed` 三语言一致；
  - **全五类采样入口、凭据解析与 `DefaultProtocol` / 装饰器贯通**：`turn`、`sideband`、`probe`、`compaction`、`recall` 全链路按 `effectiveProvider.auth.credentialRef` 解析密钥，在 `runAttempt`/`run_model_attempt`（连同仅含 8 项能力键的 `entry`）与直调 `DefaultProtocol.stream` / 内置适配器中统一物化有效 Provider 后再按 `effectiveProvider.type` 路由，确保自定义 `Protocol` 装饰器既可观测到模型有效接入配置，也能安全改写请求头/地址而不被回滚。

## Impact

- Affected specs: `openspec/specs/model-catalog/spec.md` (`0.5.0 -> 0.6.0`).
- Affected code: `typescript/`, `python/`, `rust/` 三语言原生实现（`definitions/provider`、`surface/snapshot`、`runtime/execution/sampling`、`runtime/sideband`、`runtime/execution/builtins`、`llm/attempt`、`llm/defaultProtocol` 及三内置协议适配器）、测试套件、源码外包消费验证与三层文档；零新增第三方依赖；100% 兼容既有 `0.9.0`–`0.13.0` `SESSION_SCHEMA_VERSION = 6` 会话卷。
