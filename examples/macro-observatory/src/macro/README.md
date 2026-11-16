# 金融示例的装配模块

## 职责

- 本目录是 `macro-observatory` 应用的全部金融业务实现。
- 它只从 `solaris-agent` 包的公开入口导入。
- 自己拥有频道声明、数据采集、知识检索、报告归档、HTTP 投影与调度接线。
- SDK 提供进程内 Agent 能力。
- 这里的 Web 层与业务逻辑不属于 SDK 合同。

## 文件

| 文件 | 职责 |
|---|---|
| `types.ts` | 时间常量与共享业务类型（快照、报告、行情、知识条目、图表计划等）。 |
| `channels.ts` | 用 `defineLoopChannel` 声明小时/日两个 loop 频道，绑定模型、工具面、`end` schema 与轮次推进规则。 |
| `service.ts` | 应用装配：创建 `AgentServer`、声明 MCP 知识源与工具、提交首轮输入、按节拍同步归档、计算 `macroImplementationHash` 并提供 `status()`（只读）。失败轮写一行 stderr，不在原 loop 会话上补提交。 |
| `main.ts` | 进程入口：读取 `.env`、校验参数、启动知识 MCP 服务、创建 service 与 HTTP 监听、处理信号退出。 |
| `http.ts` | 示例的 REST 投影：无参读取用 GET，带筛选/寻址的读取用 POST（`/reports/queries`、`/reports/lookups`、`/market-history/queries`），统一错误体与静态资源缓存。 |
| `protocol.ts` | 示例侧的流式预算适配：在 SDK 协议之上做逐帧体积控制，不改变 SDK 语义。 |
| `store.ts` | SQLite 归档（`node:sqlite`）：报告、快照、判定、重复项与 held information 的读写与分页。 |
| `changes.ts` | 与上一份已发布简报比较，产出变化摘要，避免连续安静时段重置基线。 |
| `report.ts` | 模型输出的 JSON schema 校验（Ajv）、证据一致性检查与图表计划校验。 |
| `charts.ts` | 图表计划 schema 与按行情/指标生成图表数据的纯函数。 |
| `indicators.ts` | 宏观指标（如 OECD 压缩包）解析。 |
| `market-data.ts` | 行情抓取与规范化。 |
| `market-session.ts` | 交易日历与闭市区间判定。 |
| `sources.ts` | 证据来源的抓取、去重、哈希与引用。 |
| `held-review.ts` | 待核实信息的保留、复核与重新开市观察。 |
| `knowledge.ts` | 示例内置的 MCP 知识库服务（Streamable HTTP），供频道通过 MCP 工具检索。 |
| `demo.ts` | 演示模式：内存数据库与虚构材料，不访问模型、外部数据或正式数据卷。 |

## 失败轮

- 失败轮（`status==='failed'`）在当次进程的归档同步里只告警一次。
- stderr 一行含 `sessionId`、`requestId`、`code`、`scheduledAt` 和公开 `retryable`。
- 分类不在 `InputView` 上，也不在示例里复制码表。
- 同 `requestId` 再 `submit` 是幂等读，`wait()` 返回已终态的 `SubmissionResult`。
- `retryable` 缺席时记 `absent`（非模型失败）。
- 读分类失败仍打告警（`retryable=absent`），不挡住本轮及其他会话的归档。

## 不补提交

- 这里不补提交。
- loop 会话只接纳一个外部输入，第二个 `requestId` 是 `input-limit`。
- 也不能把原轮的 `scheduledAt` 带到新输入上，因此快照键 `snapshotId(sessionId, scheduledAt)` 无法靠再提交对齐。
- 可重试瞬断（如 `transport`）与不可重试失败都只告警。
- 缺的那一轮由下一固定时点自然推进。
- 若以后业务必须补齐该时点，再另起 generation/workflow，用原 `scheduledAt` 做业务去重键——那是另一条归档路径，当前没有。
- 进程重启后内存去重清空，同一失败轮会再告警一次，仍然不会多出一个输入。
