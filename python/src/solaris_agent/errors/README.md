# `errors/` — 结构化错误契约

`errors/` 定义 Solaris Agent Python 实现对外暴露与内部流转的两类结构化异常：`ServiceError` 与 `ModelError`。

## 架构位置与职责边界

本模块处于基础异常契约层：

- **统一错误码与状态提示**：`ServiceError` 携带跨语言一致的稳定字符串错误码 `code`、与传输层无关的 HTTP 状态提示值 `status`（未显式传入时自动按 [util/codes.py](../util/codes.py) 的 `ERROR_STATUS` 查表取值，缺省回落 `400`）以及可选的受限诊断字典 `details`。
- **模型协议错误分离**：`ModelError` 由 [llm/](../llm/README.md) 在模型调用失败时抛出，携带归一化错误码 `code`、是否可重试标志 `retryable`、可选退避提示 `retry_after_ms` 及受限上游诊断 `details`；由 [core/model/](../core/model/README.md) 与 [core/execution/](../core/execution/README.md) 决定重试或收敛为输入终态错误。
- **零敏感数据外泄**：`details` 仅允许包含调用方有权获知的结构化定位字段（如 `constraint`、`limit`、`conversationId`、`callRef` 或经严格过滤的上游错误 `type` token），原始异常挂载在标准 `__cause__` 上供宿主诊断，绝不将工具参数正文、模型密钥或本地路径写入公开 `details`。

## 核心错误码分类

| 领域 | 代表性 `code` | 默认 `status` | 触发场景 |
|---|---|---|---|
| 会话生命周期与并发冲突 | `session-not-found`、`session-already-exists`、`session-busy`、`volume-already-open`、`queue-full`、`nothing-to-cancel`、`request-id-conflict` | `404` / `409` / `429` | 打开或删除不存在的会话；删除/重绑/分叉忙碌会话；数据卷被另一进程占用；队列已满；同 `requestId` 参数冲突 |
| 对话树、委派与协作 | `conversation-not-found`、`conversation-already-exists`、`conversation-closed`、`target-closed`、`conversation-cycle`、`invalid-reparent`、`delegation-depth-exceeded`、`max-active-children`、`not-descendant`、`self-target-forbidden`、`deadlock-detected`、`sideband-sealed` | `400` / `403` / `404` / `409` | 对话缺失、已关闭、跨子树取消、非法重挂根或成环、超深度/超子对话容量、自我目标或死锁等待、已封口旁路写入 |
| 时间线分支、`rewind` 与 `fork_session` | `stale-branch`、`rewind-point-not-found`、`safe-point-not-found`、`rewind-busy`、`rewind-id-conflict`、`invalid-branch-id`、`invalid-head`、`invalid-cursor` | `409` / `404` / `400` | `expectedHead` 已过期；回退或分叉目标安全点不存在；分支或游标参数非法 |
| 结算门控与任务板 | `invalid-settle-decision`、`invalid-normalized-output`、`board-access-denied`、`task-board-in-progress` | `500` / `403` / `409` | 宿主 `onBeforeSettle` 返回值或改写输出非法；跨对话更新或越权读取受限任务板；未清 `in_progress` 项拦截结算 |
| 实现绑定与配置 | `implementation-incompatible`、`implementation-mismatch`、`model-not-allowed`、`effort-not-allowed`、`tool-not-allowed`、`unsupported-capability` | `409` / `400` | 部署声明漂移；`rebind` 哈希不匹配；模型、推理档位或工具超出 Profile 声明 |
| 额度与人机交互 | `turn-step-limit`、`turn-model-limit`、`turn-tool-limit`、`turn-duration-exceeded`、`tool-timeout`、`approval-denied`、`approval-timed-out`、`ask-user-timed-out`、`interaction-not-found`、`interaction-already-settled` | `403` / `404` / `408` / `409` / `429` | 单 Turn 软预算、单工具看门狗或 HITL 审批/提问被拒、超时或重复结算 |
| 存储、凭证与产物边界 | `corrupt-session`、`artifact-not-found`、`artifact-forbidden`、`artifact-unavailable`、`storage-failed`、`invalid-credential`、`session-closed`、`server-closed`、`record-too-large`、`tool-arguments-too-large` | `400` / `403` / `404` / `413` / `503` | JSONL 日志损坏；产物缺失或越权读取；磁盘落盘失败；已关闭句柄调用；记录或工具参数超限 |
| 装配、指令与召回 | `invalid-profile`、`invalid-provider`、`invalid-tool`、`invalid-directive`、`invalid-arguments`、`invalid-output`、`unknown-profile`、`unknown-provider`、`recall-not-found` | `400` / `404` | 声明参数、指令行为或结构化输出非法；未知 Profile/Provider；已压缩历史单元无法定位 |

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [`__init__.py`](__init__.py) | 子包入口，重导出 `ServiceError` 与 `ModelError` |
| [service_error.py](service_error.py) | 定义 `ServiceError` 异常类（包含 `code`、`status` 与可选字典 `details`） |
| [model_error.py](model_error.py) | 定义 `ModelError` 异常类（包含 `code`、`retryable`、可选 `retry_after_ms` 与可选字典 `details`） |
