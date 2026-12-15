## MODIFIED Requirements

### Requirement: 结构化服务错误
SDK 抛出的所有服务错误 SHALL 携带稳定的机器可读 `code`、统一 HTTP `status`、清晰 `message` 与可选 JSON 对象 `details`（按需包含 `sessionId`、`conversationId`、`tool`、`callRef`、`limit`、`actual` 或 `lastCommitSeq`，绝不泄漏宿主内部对象引用）；相同失败经编程异常、活动流事件与持久历史查询呈现时 MUST 保持一致的错误码与状态码语义（其中四语言跨包统一核心映射：`499 cancelled`、`409 deadlock-detected`、`400 conflicting-behaviors`、`400 invalid-settle-preset`、`400 self-target-forbidden`、`400 invalid-output`、`400 invalid-fallback-binding`、`400 invalid-model-error-policy`、`409 invalid-reparent`、`409 reparent-cycle`、`409 max-depth-exceeded`、`403 profile-not-allowed`、`409 sideband-sealed`、`404 artifact-not-found`、`404 profile-not-found`、`404 background-task-not-found`、`409 not-paused`、`409 target-paused`、`409 effort-in-use`、`429 session-token-quota-reached`、`503 usage-overflow`、`409 session-schema-unsupported`）。

#### Scenario: 子对话越权取消兄弟对话时返回统一结构化错误码
- **WHEN** 对话 `A` 对非后代对话 `B` 调用取消并分别经工具回执与活动事件观测
- **THEN** 两处均稳定呈现 `not-descendant` 结构化约束诊断及对应 `conversationId`

## ADDED Requirements

### Requirement: 模型错误策略装配校验、运行态隔离与诊断诚实性
`AgentServerOptions.modelErrorPolicy` SHALL 作为纯运行态策略参与服务装配与错误诊断投影，并严格遵守以下可观察契约：
- **装配期零副作用校验**：`createAgentServer` MUST 在触碰磁盘、创建数据目录、获取卷/会话排他锁、连接可选 MCP 工具源或绑定 `SkillLoader` 之前同步校验 `modelErrorPolicy`；传入非法配置（非法模式、非函数、Python 异步协程函数、Go `Default` 混传 `CustomFn` 或 `Custom` 缺 `CustomFn` 等）MUST 以 **`400 invalid-server-config`**（`details: { field: "modelErrorPolicy" }`）拒绝；
- **持久化与指纹零漂移**：`modelErrorPolicy` 不写入 `SessionJournal`，不改变 `SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7，且不随 `server.updateSurface` 热更新；服务冷重启更换 `modelErrorPolicy` SHALL NOT 触发 `409 implementation-incompatible`；
- **观察流与持久化诊断诚实性**：当自定义 `modelErrorPolicy` 对非默认重试码（如 `model-error`、`invalid-stream`、`invalid-request`）决定 `retry` 时，持久化的 `attempt:<ref>:<k>.error`、`WatchStream` 发射的 `attempt_retry` 事件以及最终失败时的 `turn_failed` / `turns()` MUST 统一保留真实原始 `ModelError.code` 与经 `publicDiagnostics(code, details)` 净化的有界详情（绝不伪造 `transport` 或丢弃 `details.upstream`）；默认 `'default'` 策略下 `attempt_retry.code` 运行期取值仍严格落于 4 个 `RETRYABLE_MODEL_CODES` 内；
- **封闭枚举与读时 `retryable` 投影不变**：`RETRYABLE_MODEL_CODES`（4 项）、`NonRetryableModelCodes`（11 项）、`TRANSPORT_SOURCES`（7 项）、`INVALID_STREAM_REASONS`（16 项）及 `turns()` 基于 15 码表的读时 `retryable` 派生保持严格不变；因自定义策略回调异常或非法返回触发的 `400 invalid-model-error-policy` 属于非模型 `ServiceError`，在 `turns()` 中 MUST 省略 `retryable` 键并保留受控结构化 `details: { reason }`。

#### Scenario: 非法 modelErrorPolicy 在装配期零磁盘零锁副作用被拒，合法切换跨重启保持指纹兼容
- **WHEN** 用例 A：宿主传入非法 `modelErrorPolicy` 调用 `createAgentServer`（附带未创建目录与 `SkillLoader`）；用例 B：会话在默认策略下完成一轮后关闭服务，重启时更换为自定义 `modelErrorPolicy` 并调用 `openSession`
- **THEN** 用例 A 立即以 `400 invalid-server-config`（`details.field === 'modelErrorPolicy'`）拒绝，未创建任何目录/锁文件且未绑定 `SkillLoader`；用例 B 中 `openSession` 返回 `compatible: true`（`implementationHash` v7 逐字节不变，零 `409`）

#### Scenario: 自定义策略重试非默认错误码与回调异常时的公开投影保持诚实与枚举零漂移
- **WHEN** 用例 A：自定义 `modelErrorPolicy` 对 `model-error`（带 `upstream.type = 'gateway_reset'`）重试至耗尽 `maxAttempts: 2`；用例 B：自定义回调抛出异常触发 `400 invalid-model-error-policy`
- **THEN** 用例 A 中 `attempt:1`/`attempt:2`、`attempt_retry`、`turn_failed` 与 `turns()` 均保留 `code: 'model-error'` 与 `details.upstream.type === 'gateway_reset'`，`turns()` 读时派生 `retryable: false`；用例 B 中 `turn_failed` 与 `turns()` 报告 `code: 'invalid-model-error-policy'`、`details: { reason: 'callback-threw' }` 且 `turns()` 省略 `retryable`（不写 `true`/`false`），同时 `attempt:1` 保留原始上游失败详情；四项封闭诊断枚举集合长度与元素保持严格不变
