# `errors/` — 结构化错误契约

`errors/` 定义 Solaris Agent Python 实现对外暴露与内部流转的两类结构化异常：`ServiceError` 与 `ModelError`。

## 架构位置与职责边界

本模块处于基础异常契约层：

- **统一错误码与状态提示**：`ServiceError` 携带跨语言一致的稳定字符串错误码 `code`、与传输层无关的 HTTP 状态提示值 `status`（未显式传入时自动按 [util/codes.py](../util/codes.py) 的 `ERROR_STATUS` 查表取值，缺省回落 `400`）以及可选的受限诊断字典 `details`。
- **模型协议错误分离**：`ModelError` 由 [llm/](../llm/README.md) 在模型调用失败时抛出，携带归一化错误码 `code`、是否可重试标志 `retryable`、可选退避提示 `retry_after_ms` 及受限上游诊断 `details`；由 [core/model/](../core/model/README.md) 与 [core/execution/](../core/execution/README.md) 决定重试或收敛为输入终态错误。
- **零敏感数据外泄**：`details` 仅允许包含调用方有权获知的结构化定位字段（如 `constraint`、`limit`、`actual`、`conversationId` 或经严格过滤的上游错误 `type` token），原始异常挂载在标准 `__cause__` 上供宿主诊断，绝不将工具参数正文、模型密钥或本地路径写入公开 `details`。

## 核心错误码分类

| 领域 | 代表性 `code` | 默认 `status` | 触发场景 |
|---|---|---|---|
| 授权与访问控制 | `forbidden`、`conversation-forbidden` | `403` | 宿主 `authorize` 返回 `False`，或跨对话材料读取被明确拒绝 |
| 授权不可用 | `authorization-unavailable` | `503` | 宿主 `authorize` 返回非布尔值（暂不可确认） |
| MCP 提交者断言 | `submitter-required`、`submitter-attestation-failed` | `400` | 受保护 MCP 工具缺少可信提交者，或宿主签发没有返回非空字符串；公开错误不含身份、断言、原结果或异常正文 |
| 会话生命周期与并发冲突 | `session-not-found` / `session-busy`、`volume-already-open`、`input-limit`、`queue-full`、`nothing-to-cancel`、`loop-stopped`、`submitter-conflict` | `404` / `409` / `429` | 打开或删除不存在的会话；删除忙碌会话；数据卷被另一进程占用；超出输入或队列上限；无可取消目标；同 ID 重试声明的提交者与首次绑定缺失或不一致 |
| 时间线分支与 `rewind` | `rewind-busy`、`rewind-id-conflict`、`stale-branch`、`rewind-point-not-found`、`invalid-branch-id`、`invalid-head`、`invalid-cursor`、`compaction-busy`、`compaction-id-conflict` | `409` / `404` / `400` | 会话忙碌时发起 `rewind`；同 `operationId` 参数冲突；`expectedHead` 已过期；安全点不存在或分支/游标参数非法；未完成的手动压缩拒绝新输入或另一操作；同号手动压缩参数不一致 |
| 实现绑定与配置 | `implementation-incompatible`、`implementation-mismatch`、`invalid-configuration`、`unsupported-capability` | `409` / `400` | 恢复时绑定指纹与当前部署不一致；`rebind` 目标哈希不匹配；配置项越界或当前通道不支持该能力 |
| 存储、凭证与大小限制 | `corrupt-session`、`artifact-unavailable`、`storage-failed`、`invalid-credential`、`session-closed`、`server-closed`、`record-too-large` | `503` / `413` | JSONL 日志损坏或引用失配；已授权的续读目标文件缺失、长度或摘要不符；磁盘写入/`fsync` 失败；凭证解析失败；单批记录或附件超过上限 |
| 装配与输入校验 | `invalid-*`（含 `invalid-submitter`）、`unknown-provider`、`unknown-channel` | `400` / `404` | 声明参数非法、可信提交者形状不符、未知模型服务商或未知通道 |
| 已压缩历史召回 | `recall-not-found` | `404` | 精读引用或续扫游标不能在发起调用的已采用范围内唯一定位；`details.hint` 提示按问题重新检索 |

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [`__init__.py`](__init__.py) | 子包入口，重导出 `ServiceError` 与 `ModelError` |
| [service_error.py](service_error.py) | 定义 `ServiceError` 异常类（包含 `code`、`status` 与可选字典 `details`） |
| [model_error.py](model_error.py) | 定义 `ModelError` 异常类（包含 `code`、`retryable`、可选 `retry_after_ms` 与可选字典 `details`） |
