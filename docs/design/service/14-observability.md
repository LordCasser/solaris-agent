# 14. 执行观测、已提交事实读取与运行日志

> **架构状态说明**：本章定义会话内已提交执行事实的分粒度读取接口、完整诊断轨迹（Transcript）的冷读约束，以及运行时诊断日志（Operational Log）与会话事件日志（`SessionJournal`）的职责隔离。

## 14.1 按结构粒度拆分的执行事实读取接口

SDK 将会话执行事实按职责与体积拆分为多组结构化只读接口，避免单次查询不必要地加载无关子对话上下文或大体积附件（业务层的访问控制由宿主在调用对应接口前自行完成）：

| 只读查询接口 | 暴露的已提交事实范围 | 结构与范围边界 |
|---|---|---|
| `view` / `listConversations` / `listDirectives` | 会话状态、当前 `foregroundConversationId`、对话注册表拓扑与状态、指令投递状态及终态 `output` | 仅返回控制元数据与交付结果，不加载对话消息或附件正文 |
| `messages(conversationId, branchId)` | 指定对话在指定分支路径上的公开对话消息列表 | 严格按所选对话与分支祖先链过滤，不混入旁支或其他对话消息 |
| `activity` / `taskBoard` / `watch` | 对话实时阶段、语义级当前活跃标题 `activeHeadline` 与可选 `taskBoard` 进度摘要、任务黑板完整快照、在途与已闭合工具摘要（`callRef`、工具名、轨道、状态、`argsDigest`）、待批人工审批票据及流式增量预览 | 仅展示参数摘要，不内联大体积参数或原始证据全文 |
| `response(requestRef)` / `contextBudget(requestRef)` | 指定已提交模型响应正文与有序 `blocks`，以及冻结请求窗口预算快照 | 未提交完整响应的在途或中断请求返回 `response-not-found` |
| `toolFacts` / `readArtifact` | 指定对话内已闭合工具调用的记录摘要，以及按 UTF-8 安全字节范围分页读取不可变原始证据附件 | `readArtifact` 校验附件归属并按字符边界安全切片 |

### 完整诊断轨迹导出（Full Transcript）的只读红线

若宿主面向运维排障开放整份会话全量轨迹导出，必须严格遵守 [第 4.4 节](../runtime/04-storage.md#44-只读查询零副作用与日志完整性校验) 的冷只读零副作用原则：仅读取到 `main.jsonl` 最后一个完整换行边界，绝不截除尾行、不补写状态，也不拿外部标准输出日志拼凑未落盘的工具结果。

## 14.2 运维运行日志（Operational Log）的隔离准则

运维日志用于向宿主监控系统报告底层存储故障、网关协议异常或慢观察者断流事件，与承载会话状态的 `main.jsonl` 严格解耦：

1. **宿主可选回调接线**：SDK 默认不向进程 `stdout`/`stderr` 打印非结构化文本，也不强绑特定遥测框架，而是通过 `ServerOptions.log` 可选回调（或类型化 `ServiceError` 返回值）输出包含稳定错误码 `code`、`sessionId`、`conversationId`、`commitSeq` 的结构化诊断事件。
2. **敏感正文与凭证零残留**：运维日志与 `ServiceError.details` 严禁包含 BYOK 明文密钥、用户输入原文、模型输出正文或工具原始证据内容。
3. **单向无干扰**：宿主 `log` 回调即使自身抛出异常亦被运行时安全捕获忽略，绝不影响已落盘的会话提交；反之，若底层 `SessionJournal` 磁盘写入失败，则立即按 [第 4.3 节](../runtime/04-storage.md#43-单写事件日志提交协议与写入顺序) 熔断停止当前会话句柄。
