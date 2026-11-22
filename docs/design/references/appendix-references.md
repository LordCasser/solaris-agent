# 附录 A. 来源与采用范围

本附录记录 Solaris Agent 架构设计过程中调研过的外部开源/内部项目固定版本、源码核实依据及具体采用边界。当前 SDK 的权威行为合同以根 [OpenSpec](../../../openspec/README.md) 与设计正文为准；历次方案演进与审查修正存盘于 [审查记录](review-history.md)。为保持跨文档引用稳定，本附录保留原有的 `A.x` 节编号。

## A.1 来源与证据范围

Solaris Agent 的设计源于云端多场景安全与数据智能服务的共同工程诉求：单次 NL2SQL 生成、分阶段程序受控告警研判、多轮交互式威胁狩猎以及固定节拍周期巡检。围绕“单节点持久卷独占、最小外部依赖、TypeScript/Rust/Python 三语言原生实现对齐”的约束，系统在设计期间重点调研并拆解了 **Pi Durable**、**Grow** 与 **Harness²** 等项目的源码实现。

借鉴原则：

- **只借鉴机制思想，不引入外部运行时依赖**：正文对 Pi Durable 或 Grow 的引用仅限于采纳其已被代码验证的状态机边界（如按 `requestId` 首次接纳去重、闭合步压缩边界、同文件分支前驱链、`providerId/modelId` 计量口径），Solaris Agent 独立编写三语言原生实现，不依赖这些项目的包或二进制。
- **固定 Commit 证据**：所有外部源码引用均锁定在调研当时的具体 Git Commit SHA，不跟随上游浮动分支。

## A.2 核实结论与源码依据（Pi Durable）

针对 `earendil-works/pi`（固定 Commit：`9a3ca68bda4db67efc506ec114bffe64635e8569`）的核实结论与取舍如下：

### A.2.1 输入接纳与查询

- **上游依据**：`packages/durable/src/harness/submissions.ts`（L161–L241）在写入前检查 `requestId` 是否已存在，若存在则直接返回原 `Submission` 而不比对新请求正文；`packages/durable/src/harness/harness.ts`（L242–L375）在根会话创建时将初始化配置原子写入，重复创建不覆盖已有配置。
- **Solaris 采用边界**：采纳“`createSession` 按 UUID 幂等初始化、`submit` 按 `requestId` 首次接纳去重且不覆盖原正文”的语义；同时在 Solaris 中增加了宿主三态 `authorize` 前置复核。

### A.2.2 JSONL 与持久性

- **上游依据**：`packages/durable/src/storage/jsonl/storage.ts`（L278–L307、L507–L535）定义了追加写入、尾部未完成半行截除以及主日志完整性校验逻辑。
- **Solaris 采用边界**：采纳“单会话每行一个完整 UTF-8 JSON 提交批次、恢复时仅允许截除末尾无换行半行、中间行损坏直接报错停止”的存储规则；不采用 Pi 的多辅助文件与增量任务垃圾回收格式，改为支持可整体重建的按需派生读索引。

### A.2.3 工具选择与权限

- **上游依据**：`packages/durable/src/harness/agent.ts`（L184–L314）与 `tasks/tool.ts` 将工具注册、可见性过滤与执行期派发门分开管理。
- **Solaris 采用边界**：简化为 `server.registeredTools`、`channel.tools` 与 `conversation.tools` 三级集合交集，移除多层 `modelTools`/`callers` 嵌套配置，并在工具执行门内统一结合数据来源（`sources`）做实时授权复核。

### A.2.4 子工作委派与收尾监督

- **上游依据**：`packages/durable/src/harness/tasks/agent.ts` 与 `submission.ts` 要求父任务对子任务的生命周期负责，父任务取消或失败时级联取消未完结子任务。
- **Solaris 采用边界**：采纳“受监督父子生命周期与级联取消收尾”原则，但移除通用的持久化 `Task` 抽象，直接用 `Conversation`、`Turn` 与发起方工具 `callRef`（或 workflow 稳定 `key`）表达父子归属。

## A.6 LLM Provider 接入证据

在模型协议与凭证隔离设计（[第 7 章](../runtime/07-models.md)）中，参考了以下工程实践：

- **协议流与业务状态解耦**：底层协议处理器仅负责将一次 HTTP SSE 流转换为标准化的 `delta`、`usage`、`result` 事件流并归一化错误码，不在协议层内部隐式重发请求或直接写会话日志。
- **BYOK 引用与密钥零落盘**：借鉴 Grow 的 Endpoint 凭证分离模式，会话配置与请求快照只保存字符串标识 `credentialRef`，每次发起网络请求前由宿主回调解析内存密钥，从而同时支持合规密钥轮换与日志脱敏安全。

## A.8 缓存与上下文预算的设计依据

在上下文窗口预算与阻塞压缩设计（[第 8 章](../runtime/08-context-budget.md)）中，核心依据如下：

- **完整载荷静态估算 + 安全余量（`headroomTokens`）**：跨模型服务商部署时，本地往往无法运行与远端完全一致的私有 Tokenizer。采用协议序列化后的 UTF-8 字节数除以 3（向上取整）并搭配至少 `max(1024, 5% × contextTokens)` 的安全余量，可在零外部依赖下稳定预防绝大多数窗口溢出；极端情况下远端仍返回长度超限时，再由单次阻塞压缩兜底。
- **按闭合步（Closed Step）切分压缩前缀**：多步工具调用模型要求每个 `assistant` 的 `tool_calls` 消息后必须紧跟配对的 `tool` 回执消息。因此压缩切点必须严格落在所有工具回执均已闭合的 `step` 边界上，并始终保留固定系统指令与用户的外部任务输入原文。

## A.13–A.17 异步压缩、Sideband 与对话间通信依据

在辅助采样（[第 11.6 节](../runtime/11-execution-boundaries.md#116-sideband隔离的辅助采样设计模型)）与同会话对话间通信（[第 12 章](../runtime/12-agent-communication.md)）的设计中，参考了 Grow（固定 Commit：`0a0dd07cd3aa35d39365ae971df8f9b316185c9d`）与 Harness²（固定 Commit：`1cfe254e8d25b15f37048c3730134686abe60335`）的相关机制：

- **无工具旁路快照问答（`ask`）**：参考 Grow 的 `SidebandRequest` 机制，从目标对话最近一次闭合边界提取只读上下文快照，在末尾追加询问并发起无工具采样。结果仅返回给询问方工具调用，不写入目标对话历史，也不打断目标正在进行的模型流。
- **安全边界消费的内部消息（`send`）**：参考 Grow `coordination.rs` 的收件箱投递模式，`send` 写入目标活动 `Turn` 的持久收件箱后立即返回接纳回执；目标 `Turn` 仅在当前工具批次全部闭合后的安全采样边界批量消费收件箱消息。
- **无采样显式等待与有向图防死锁（`observe(wait=true)`）**：父子或兄弟对话协同等待时，挂起原 `conversation_observe` 工具调用并释放模型/工具信号量；在接纳等待前结合隐式父子收尾依赖（`Parent → Child`）与显式等待边（`Waiter → Target`）执行环路检测，从根源上阻止死锁。

## A.36 命令转后台与跨 Step 执行

针对 [待排期特性](../validation/deferred-features.md#命令前台等待后转后台) 中记录的“长耗时命令前台等待后转后台”候选方案，对比了 Grow（固定 Commit：`389e600fd32540e4710a1e2d465afe66b306dd55`）终端后台任务的实现：

| 机制维度 | Grow 的实现方式 | Solaris 候选方案的收敛边界 |
|---|---|---|
| 前台工具闭合与后台存活 | 前台等待超时后返回后台任务 ID 并闭合当前 `tool_result`，进程继续存活 | 采纳“回执闭合与作业终结分离”，允许作业在同一 `Turn` 内跨多次模型请求存活 |
| 完成通知投递时机 | 作业完成通知在采样边界并入当前 `Turn`，若会话已空闲则可自动唤醒开启新 `Turn` | 仅允许在当前活动 `Turn` 的安全采样边界并入通知；**不采用**跨 `Turn` 自动唤醒，要求 `Turn` 结束前必须收尾所有所属作业 |
| 主动查询与通知去重 | 通过消费标记协调主动读取与自动通知，且查询超时不误标为已消费 | 保留相同的持久化接纳与消费去重规则 |

## A.37–A.39 HTTP 语义、概念取舍与 MCP 依赖

- **HTTP 状态码与方法语义（A.37）**：参考交付层的 `GET`、`PUT`、`POST`、`DELETE` 及 `200`/`201`/`202`/`204`/`409` 语义遵循 [RFC 9110](https://www.rfc-editor.org/rfc/rfc9110.html)；`POST .../inputs` 的幂等性由请求体中的业务 `requestId` 与服务端持久去重保证。
- **核心概念收敛（A.38）**：Solaris Agent 将执行模型收敛为 `Channel`、`Session`、`Submission`、`Conversation`、`Turn`、`requestRef`/`attempt` 与 `callRef`，移除了冗余的通用 `Task` 与独立持久 `Step` 对象。
- **MCP 与运行时校验依赖（A.39）**：三语言分别采用官方 MCP 客户端库（或标准 Streamable HTTP 协议实现）与各自的 Schema 校验器（如 TypeScript 的 Ajv、Python 的 `jsonschema`、Rust 的 `serde_json` 与 Schema 校验器），所有外部工具调用均在 Solaris `Core` 的工具执行门内完成权限、来源与幂等恢复控制。
