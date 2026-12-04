# 14. 执行观测、只读轨迹闭环与运行日志

> **架构状态说明**：本章定义 `v0.20.0`（Schema v7）会话内已提交执行事实的分粒度只读轨迹闭环（覆盖 `Session` 与 100% 无锁 `SessionInspector`）、18 类事件族有界 `WatchStream`、按码白名单净化诊断 `publicDiagnostics`，以及运维日志与 `journal.jsonl` 的职责隔离。

## 14.1 按结构粒度拆分的完整只读轨迹闭环

SDK 提供零直读日志、零副作用的完整只读轨迹 API（业务访问控制由宿主在调用前自行完成），且全部查询均可在无锁只读句柄 **`server.inspectSession(sessionId)`**（`SessionInspector`）上跨进程安全执行：

| 只读查询接口 | 暴露的已提交事实范围 | 结构、性能与范围边界 |
|---|---|---|
| `server.listSessionSummaries()` / `server.modelDefaults()` / `server.profiles()` | 卷内会话摘要（逐项容错，含 `unsupportedSchema`）、O(1) 全局实时默认模型快照与深度隔离 `Profile` 目录 | 零盘读（`modelDefaults`/`profiles`）或有界首行/索引扫描，绝不泄漏密钥或内部可变引用 |
| `view` / `conversations.list()` / `branches()` / `listSafePoints()` | 会话控制元数据（`rootConversationId`、`foregroundConversationId`）、对话拓扑与开放槽位、分支树与安全点 | 不加载消息正文或附件；未知 `branchId` 统一报 `404 branch-not-found` |
| `messagesPage(opts)` / `messageSummaries(opts)` | 索引化四模式分页（`latest`/`before`/`after`/`around`，支持 `maxBytes`、冻结 `branchId`、原生 `role: "event"`）与轻量大纲（含 `event?`，无旧版 `synthetic`，按 Unicode 码点截断） | 按需浅读取目标页消息，热索引命中时 `messageSummaries` 零正文盘读 |
| `turns(opts?)` / `toolFacts(opts?)` / `toolFactsByRefs(refs)` | 轮次轨迹（三语言统一 15 码读时派生 `retryable` 与白名单净化顶层 `details`）与闭合工具事实（可选 `includeArguments`） | 支持指定冻结 `branchId` 黑盒等价查询，严禁因查询触发全历史物化 |
| `artifactSource(ref)` / `readArtifact(ref, opts?)` | 零盘读附件溯源（含 `message_image(role: "event")` 与 8 级确定性 CAS 决胜序）及验签 UTF-8 安全字节切片（附 `source`） | 仅按需读取指定附件切片，发现哈希失配立即报 `503 corrupt-session` |
| `server.listTools()` / `session.listTools()` / `activity()` / `taskBoard()` | 6 态实时工具视图（含决定层覆盖作用域）、实时活动快照（含 `model` / `effort?` / `activeHeadline` / `pendingInteractions` / `taskBoard` 摘要）与任务黑板全量快照 | 仅展示有界摘要，不内联大体积参数或原始证据全文 |
| `response(ref)` / `context()` / `contextBudget(ref?)` / `usage(filter?)` | 已提交模型响应、实时/冻结窗口预算与三语言齐平 `usage-statistics@0.4.0`（含 7 字段 `cache` 与 `503 usage-overflow`） | 未提交完整响应报 `404 response-not-found`；只读查询零日志写入 |
| `watch(scope?)` | 18 类事件族实时有界观察流（`snapshot`、`delta`、`turn_*`、`conversation_state`、`conversation_binding`、`tool`、`tool_progress`、`usage`、`attempt_retry`、`interaction`、`task_board`、`compaction_*`、`tools_changed`、`skills_changed`） | `128` 条或 `1 MiB` 共享上限，慢消费端以 `503 slow-observer` 显式结流 |

### 完整诊断轨迹导出的冷只读红线

面向运维排障导出全量轨迹时必须严格遵守 [第 4.4 节](../runtime/04-storage.md#44-只读查询零副作用与日志完整性校验) 的冷只读零副作用原则：通过 `SessionInspector` 仅读取到 `journal.jsonl` 最后一个完整换行边界，绝不截除尾行、不修改侧车索引、不补写状态，也不暴露内部私有 `Journal` 实例。

## 14.2 封闭无散文诊断（`publicDiagnostics`）与运维日志隔离

运维日志与错误诊断严格与 `journal.jsonl` 业务提交解耦，并实行强制脱敏白名单：

1. **按错误码索引的白名单净化（`publicDiagnostics(code, details)`）**：所有落盘至 `attempt.error.details`、`turn.error.details` 以及推送至 `WatchStream`（`attempt_retry` / `turn_failed`）的模型错误详情均经白名单净化，仅保留封闭无散文定位字段——`transport`（封闭 7 枚举 `source` + 有界 `elapsedMs`/`bytes?`/`status?`）、`model-error`（仅安全 ASCII `upstream.type`，绝不含 `upstream.message`）、`incomplete-stream`（`elapsedMs`/`bytes?`）、`stream-idle-timeout`（`limit`/`elapsedMs`）、`rate-limit`（`status?`/`retryAfterMs?`）与 `invalid-stream`（互斥双形态：2xx 非 SSE 的 `status`/`code?`，或 SSE/L2 封闭 16 枚举 `INVALID_STREAM_REASONS` 的 `reason`），剥离一切上游散文与未知键。
2. **默认零 `stderr` 与宿主可选回调**：SDK 默认不向进程 `stdout`/`stderr` 打印非结构化文本（零默认 `stderr` 写入），通过可选日志回调与结构化 `ServiceError`/`ModelError` 报告故障；严禁残留 BYOK 明文密钥、用户输入原文、模型输出正文或工具原始证据。
3. **单向无干扰**：宿主日志回调抛出的异常由运行时安全捕获忽略，绝不干扰已落盘会话提交；反之，底层 `SessionJournal` 写入失败立即按 [第 4.3 节](../runtime/04-storage.md#43-单写事件日志提交协议与-512-kib-分块终结事务) 熔断会话句柄。
