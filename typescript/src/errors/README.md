# `errors/` — 结构化错误契约

`errors/` 定义 Solaris Agent 对外暴露与内部流转的两类结构化错误：`ServiceError` 与 `ModelError`。

## 架构位置与职责边界

本模块处于零依赖的基础契约层：

- **统一错误码与状态提示**：`ServiceError` 携带跨语言一致的稳定字符串错误码 `code`、与传输层无关的 HTTP 状态提示值 `status`（如 `400`、`403`、`404`、`409`、`413`、`503`）以及可选的受限诊断字典 `details`。
- **模型协议错误分离**：`ModelError` 由 [llm/](../llm/README.md) 在模型调用失败时抛出，携带归一化错误码 `code`、是否可重试标志 `retryable`、可选退避提示 `retryAfterMs` 及受限上游诊断 `details`；由 [core/model/](../core/model/README.md) 与 [core/execution/](../core/execution/README.md) 根据重试策略和轮次状态决定继续重试或收敛为业务失败。
- **零敏感数据外泄**：`details` 仅允许包含调用方有权获知的结构化定位字段（如 `constraint`、`limit`、`actual`、`conversationId` 或经严格过滤的上游错误 `type` token），原始异常可挂载在标准 `Error.cause` 上供宿主内部日志诊断，绝不将工具参数正文、模型密钥或本地路径拼入公开 `details`。

## 核心错误码分类

| 领域 | 代表性 `code` | 默认 `status` | 触发场景 |
|---|---|---|---|
| 授权与访问控制 | `forbidden`、`conversation-forbidden` | `403` | 宿主 `authorize` 返回 `false`，或跨对话材料读取被明确拒绝 |
| 授权不可用 | `authorization-unavailable` | `503` | 宿主 `authorize` 返回非布尔值（暂不可确认） |
| 会话生命周期与并发冲突 | `session-not-found` / `session-busy`、`volume-already-open`、`input-limit`、`nothing-to-cancel`、`loop-stopped`、`submitter-conflict` | `404` / `409` | 打开或删除不存在的会话；删除忙碌会话；数据卷被另一进程占用；超出单输入限制或无可取消目标；重试声明的提交者与首次绑定缺失或不符 |
| 时间线分支与 `rewind` | `rewind-busy`、`rewind-id-conflict`、`stale-branch`、`rewind-point-not-found`、`invalid-branch-id`、`invalid-head` | `409` / `404` / `400` | 会话忙碌时发起 `rewind`；同 `operationId` 参数冲突；`expectedHead` 已过期；安全点不存在或分支参数非法 |
| 实现绑定与配置 | `implementation-incompatible`、`implementation-mismatch`、`invalid-configuration`、`unsupported-capability` | `409` / `400` | 恢复时绑定指纹与当前部署不一致；`rebind` 目标哈希不匹配；配置项越界或当前通道不支持该能力 |
| 存储、凭证与大小限制 | `corrupt-session`、`storage-failed`、`invalid-credential`、`session-closed`、`record-too-large` | `503` / `413` | JSONL 日志损坏或引用失配；磁盘写入/`fsync` 失败；凭证解析失败；单批记录或附件超过上限 |
| 装配与输入校验 | `invalid-*`（含 `invalid-submitter`）、`unknown-provider`、`unknown-channel` | `400` / `404` | 声明参数非法、提交者不是两个非空字符串、未知模型服务商或未知通道 |
| MCP 提交者断言 | `submitter-required`、`submitter-attestation-failed` | `400` | 受保护 MCP 工具没有唯一可信提交者；签发失败、派发门缺失或调用已失去出站资格。公开错误不附带身份或签发异常 |

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [serviceError.ts](serviceError.ts) | 定义并导出 `ServiceError` 类（继承自 `Error`，包含 `code`、`status`、可选非空对象 `details` 与可选 `cause`） |
| [modelError.ts](modelError.ts) | 定义并导出 `ModelError` 类（继承自 `Error`，包含 `code`、`retryable`、可选 `retryAfterMs` 与可选 `details`） |
