# `errors/` — 结构化错误契约

`errors/` 定义 Solaris Agent 对外暴露与内部流转的两类结构化错误：`ServiceError` 与 `ModelError`。

## 架构位置与职责边界

本模块处于零依赖的基础契约层（L0）：

- **统一错误码与状态提示**：`ServiceError` 携带跨语言一致的稳定字符串错误码 `code`、与传输层无关的 HTTP 状态提示值 `status`（如 `400`、`403`、`404`、`409`、`413`、`503`）以及可选的受限诊断字典 `details`。
- **模型协议错误分离**：`ModelError` 由 [llm/](../llm/README.md) 在模型调用失败时抛出，携带归一化错误码 `code`、是否可重试标志 `retryable`、可选退避提示 `retryAfterMs` 及受限上游诊断 `details`；由 [runtime/execution/](../runtime/execution/README.md) 根据重试策略和轮次状态决定继续重试或收敛为业务失败。
- **有界诊断边界**：`details` 仅允许包含调用方有权获知的结构化定位字段（如 `constraint`、`limit`、`actual`、`conversationId`、`profileId`、`skillId`、`toolName` 或经按错误码白名单校验的上游 `status` 与 `upstream.{type, code, message}`［`message` 去首尾空白并按 UTF-8 码点边界截断至 `<= 4096` 字节，不做 SDK 侧脱敏改写］），原始异常可挂载在标准 `Error.cause` 上供宿主内部日志诊断，绝不将工具参数正文、模型密钥或本地路径拼入公开 `details`。

## 核心错误码分类（v0.19.0）

| 领域 | 代表性 `code` | 默认 `status` | 触发场景 |
|---|---|---|---|
| 服务器装配与表面校验 | `invalid-server-config`、`invalid-provider`、`invalid-provider-id`、`invalid-provider-url`、`invalid-endpoint`、`invalid-auth`、`invalid-proxy`、`invalid-model`、`invalid-models`、`invalid-output-limit-field`、`unsupported-provider`、`duplicate-provider`、`invalid-profile`、`invalid-limits`、`duplicate-profile`、`invalid-tool`、`reserved-tool-name`、`tool-name-conflict`、`tool-not-registered`、`invalid-skill`、`invalid-skill-id`、`skill-not-registered` | `400` / `409` | 构造 `AgentServer`、`createDefaultProtocol`、`createSkillLoader`、`defineProfile`、`defineTool`、技能解析/发现、`updateLimits` 或 `updateSurface` 时声明非法、冲突或引用未注册资源 |
| 运行期表面热更新与重入 | `surface-in-use`、`model-in-use`、`effort-in-use`、`invalid-fallback-binding`、`skill-loader-managed`、`reentrant-surface-update`、`tool-group-not-found`、`loader-closed` | `400` / `404` / `409` / `503` | 试图移除或破坏性替换正在被活跃分支/排队指令/在途 `pendingSpawn` 引用的 Profile、模型、档位或预设；自定义 `bindingFallback` 返回非法或越界回落绑定（`400 invalid-fallback-binding`）；已绑定 `SkillLoader` 时外部调用 `updateSurface({ skills })`；在 `CommitMutex` 临界区内重入调用表面变更或 `SkillLoader.reload()`；未知工具组或对已关闭的 `SkillLoader` 调用 `reload()` |
| 会话生命周期、锁与分叉 | `session-not-found`、`session-already-open`、`volume-already-open`、`session-busy`、`session-closed`、`session-schema-unsupported`、`session-token-quota-reached`、`safe-point-not-found` | `404` / `409` / `429` / `503` | 打开或删除不存在的会话；数据卷或会话已被其他进程/实例占用；会话忙碌时删除或全量操作；旧/未来 Schema 版本不兼容（v0.19.0 仅支持 v7）；达到会话 Token 配额（`429 { limit, actual }`）或分叉安全点不存在 |
| 时间线分支、`rewind` 与 `rebind` | `branch-not-found`、`rewind-point-not-found`、`rewind-busy`、`stale-branch`、`invalid-request-id`、`request-id-conflict`、`implementation-incompatible`、`implementation-mismatch`、`profile-not-found`、`invalid-instruction-preset`、`invalid-settle-preset` | `400` / `404` / `409` | 分支或回退安全点不存在；`rewind()` 繁忙冲突或目标点缺失；`expectedHead` 已过期；非法 `requestId` 或同 `operationId` / `requestId` 参数冲突；冷打开结构指纹 v7 不兼容、`rewind()`/`rebind()` 目标不匹配或引用未知 Profile（`404 profile-not-found`） |
| 对话、指令、委派、配置与策略 | `conversation-not-found`、`conversation-closed`、`cannot-close-root`、`target-closed`、`target-paused`、`not-paused`、`self-target-forbidden`、`invalid-directive`、`conflicting-behaviors`、`model-not-allowed`、`modality-not-supported`、`effort-not-allowed`、`invalid-sampling`、`context-overflow`、`tool-outside-pool`、`tool-not-allowed`、`skill-not-allowed`、`skill-not-found`、`invalid-spawn-resolution`、`profile-not-allowed`、`max-depth-exceeded`、`invalid-reparent`、`reparent-disabled`、`reparent-cycle`、`not-descendant`、`deadlock-detected` | `400` / `403` / `404` / `409` | 对话不存在、已关闭或试图关闭根对话；`conversation_delegate` 目标关闭/暂停（`409 target-closed`/`target-paused`）或自指（`400 self-target-forbidden`）；对非 `paused` 对话调用 `resume()`（`409 not-paused`）；指令/配置槽位冲突（`400 conflicting-behaviors`）；模型/模态/思考强度/采样输出上限/发前硬超窗（`400 context-overflow`）/技能/工具超出当前边界；子对话委派、配置、重挂（含对根或已关闭节点 `409 invalid-reparent`）或同步观测触发环路（`409 deadlock-detected`）/深度/权限限制 |
| 工具执行、旁路、审批、证据与后台任务 | `invalid-arguments`、`invalid-tool-result`、`invalid-output`、`sideband-sealed`、`artifact-not-found`、`artifact-unavailable`、`background-task-not-found`、`result-unknown`、`interaction-not-found`、`interaction-already-settled`、`cancelled`、`turn-duration-exceeded`、`deadline` | `400` / `404` / `408` / `409` / `499` / `503` | 工具参数或返回值非法；旁路输出校验失败（`400 invalid-output`）或二次封口提交（`409 sideband-sealed`）；证据附件不存在（`404`）或校验损坏（`503`）；后台任务不可见或结果未知；HITL 交互项不存在或已以不同载荷终结；轮次/请求取消（`499 cancelled`）或单轮/挂起超时（`408 turn-duration-exceeded`） |
| 存储、观测与内部故障 | `corrupt-session`、`storage-failed`、`invalid-change`、`invalid-json`、`record-too-large`、`call-not-found`、`response-not-found`、`usage-overflow`、`slow-observer`、`internal-error` | `400` / `404` / `413` / `503` | JSONL/附件损坏、usage 子字段 `null` 污染或摘要失配（`503 corrupt-session`）；安全整数溢出（`503 usage-overflow`）；磁盘写入/`fsync`/锁故障；单批记录超过 1 MiB；观测流消费过慢触发背压断开 |
| 模型协议错误（`ModelError`） | 可重试 4 码（`transport`、`rate-limit`、`incomplete-stream`、`stream-idle-timeout`）；不可重试 11 码（`context-overflow`、`context-budget`、`model-auth`、`invalid-request`、`invalid-stream`、`invalid-usage`、`unsupported-finish-reason`、`protocol-closed`、`model-error`、`model-output-too-large`、`model-stream-too-large`） | —（`retryable` 标志） | 上游协议或 L2 尝试层的传输异常、HTTP 429/5xx、流空闲超时、截断/空流、认证、上下文溢出、畸形流帧或超出语义/流字节上限，携带按错误码白名单净化的有界 `details`（`transport`/`upstream.{type, code, message}`［`message <= 4096` UTF-8 字节原样保留］/`status`/`retryAfterMs`/`elapsedMs`/`bytes`/`limit`/`code`/`reason`，其中 `invalid-stream` 的 SSE/L2 校验原因严格取自封闭 16 枚举 `INVALID_STREAM_REASONS`） |

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [serviceError.ts](serviceError.ts) | 定义并导出 `ServiceError` 类（继承自 `Error`，包含 `code`、`status` 与可选 `details`） |
| [modelError.ts](modelError.ts) | 定义并导出 `ModelError` 类、`RETRYABLE_MODEL_CODES`、`TRANSPORT_SOURCES`、封闭 16 枚举 `INVALID_STREAM_REASONS` / `INVALID_STREAM_REASON_SET` 及 `ModelErrorDetails`/`InvalidStreamReason`/`RetryableModelCode`/`TransportSource`/`TransportDiagnostic`/`UpstreamDiagnostic`（含可选 `type`/`code`/`message`/`truncated`）类型 |
