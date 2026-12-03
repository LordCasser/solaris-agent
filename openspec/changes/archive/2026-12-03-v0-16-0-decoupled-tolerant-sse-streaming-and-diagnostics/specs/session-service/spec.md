## MODIFIED Requirements

### Requirement: 模型失败的公开重试分类

模型协议失败 SHALL 在三语言公开失败轮次投影面（`turns()`）统一附带读时派生的 `retryable` 布尔（Python/Rust 同时按读时投影在顶层同步暴露 `details` 并保留 `error` 对象兼容），含义为「以同一冻结请求再发一次是否可能得到不同结果」，并作为 `Profile.limits.modelRetry` 受控步内退避重试的封闭资格集合依据。它 SHALL NOT 表示终态可原地恢复或远端工具副作用可重做。`retryable` SHALL NOT 进入持久记录：它随公开投影按 `code` 由三语言一致的单一 15 码派生函数生成，因此词表调整不会让历史记录与当前分类产生两套结论。派生表 SHALL 覆盖该语言协议层会产出的全部模型码，并由枚举测试与协议层自身的 `(code, retryable)` 映射比对，禁止出现「协议可重试、公开面不写该键」的静默缺口。

持久化的 `attempt.error.details`、`turn.error.details`（针对模型错误；非模型 `ServiceError` 维持其既有结构化 `details`）以及 `WatchStream` 的 `attempt_retry.details` / `turn_failed` 详情 MUST 经按错误码索引的受控白名单过滤器 `publicDiagnostics(code, details)` 净化，仅允许无散文定位结构进入持久日志与公开事件：`transport`（封闭 7 枚举 `source` + 有界 `elapsedMs`/`bytes?`/`status?`）、`model-error`（仅提取安全 ASCII token `upstream.type`，严禁包含 `upstream.message`）、`incomplete-stream`（`elapsedMs`/`bytes?`）、`stream-idle-timeout`（`limit`/`elapsedMs`）、`rate-limit`（`status?`/`retryAfterMs?`）与 `invalid-stream`（互斥双形态：2xx 非 SSE 失败的 `status`[`200..=299`]/`code?`，或 SSE/L2 校验失败的封闭 16 枚举 `reason`），并剥离一切未知键、非法 `reason` 与跨错误码混入键。

#### Scenario: 可重试与不可重试的边界
- **WHEN** 读取一次模型失败的公开错误
- **THEN** `transport`、`rate-limit`、`incomplete-stream`、`stream-idle-timeout` 为可重试；`context-overflow`、`context-budget`、`model-auth`、`invalid-request`、`invalid-stream`、`invalid-usage`、`unsupported-finish-reason`、`protocol-closed`、`model-error`、`model-output-too-large`、`model-stream-too-large` 为不可重试
- **AND** 期限到期、逻辑额度耗尽、恢复结果未知、工具参数或执行失败、策略或边界拒绝、存储故障与会话损坏属非模型失败，不写 `retryable`

#### Scenario: 上游 token 的语义歧义不进入可重试桶
- **WHEN** 上游用同一 token（例如 `api_error`）既表示瞬态服务故障，又表示确定性的输出预算耗尽
- **THEN** 该 token 不映射为可重试的 `transport`；它落 `model-error` 并保留 `upstream.type`（即使内存态曾解析过 `upstream.message` 也不得连带丢弃 `upstream.type` 或泄露 `upstream.message`），由宿主依据稳定码与摘录判定，SDK 不据上游文案或单一 token 承诺可重试性

#### Scenario: transport 与 stream-idle-timeout 失败经白名单持久化至 attempt 与 turn 详情且不污染 stderr
- **WHEN** 模型采样遭遇中途 `stream-read-exception`（耗尽重试后整轮失败），期间上游错误体包含任意散文与密钥片段
- **THEN** `attempt.error.details`、`turn.error.details`、`turns()` 投影与 `turn_failed` 均携带 `{ transport: { source: 'stream-read-exception', elapsedMs, bytes } }`（且 `turns()` 读时派生 `retryable: true` 而日志中不落盘 `retryable`），不含任何上游散文或密钥，且默认向 `stderr` 写入 `0` 字节

#### Scenario: invalid-stream 失败经封闭 16 枚举白名单持久化至 attempt 与 turn 详情且严禁与 status 混出
- **WHEN** 模型采样因上游非法 `delta` 遭遇 `invalid-stream`，且调用 `publicDiagnostics('invalid-stream', ...)` 传入合法 `reason`、非法任意散文 `reason` 或同时混入 `status: 200` 与 `reason`
- **THEN** 持久记录、`turns()` 与 `turn_failed` 仅保留 `{ reason: 'invalid-delta' }`（`turns()` 读时派生 `retryable: false`）；非法散文 `reason` 被剥离为无详情；同时存在 `status: 200` 与 `reason` 时互斥保留 `{ status: 200 }` 而不混出 `reason`
