# Solaris Agent 架构设计

Solaris Agent 是部署在自有服务器上的进程内 Agent SDK，提供 TypeScript、Rust、Python 三套原生实现。业务应用通过公开包入口注册模型目录、工具与四类业务通道（`generation`、`workflow`、`interactive`、`loop`），SDK 负责持久接纳请求、构建模型上下文、调度工具与受监督子调查、维护分支时间线与执行检查点，并处理停止优先级与进程重启恢复。

本文档集描述三种语言实现共用的系统边界、状态归属、数据契约与演进架构：

- **可验收的当前合同**：以根 [OpenSpec](../../openspec/README.md) 下的 12 份规格文件为准，跨语言对齐进展与验证记录见 [实现矩阵](../implementation-matrix.md)。
- **语言原生实现说明**：各语言的公开导出 API、并发模型与模块结构分别见 [TypeScript](../../typescript/README.md)、[Rust](../../rust/README.md) 与 [Python](../../python/README.md)。三种语言遵循共同的可观察执行语义，但内部目录结构、类型定义与 JSONL 编码按各语言工程惯例独立实现。
- **包交付与版本治理**：SDK 核心以版本化语言包（npm tarball、Python wheel、Rust `.crate`）交付。应用通过版本升级获取核心更新，内部 Journal、内存队列和派生索引不作为公共扩展点。包消费规则见 [开发指南](../development.md#sdk-包消费与发布检查)，整体版本与共同 Schema 的映射关系见 [根 README](../../README.md#版本与兼容性)。

## 当前已交付能力与后续演进边界（v0.2.0）

设计文档同时记录已落地的核心机制与预留的目标演进设计。阅读各专题时，以表中边界区分当前 SDK 能力与后续阶段规划：

| 领域 | 当前已实现能力（v0.2.0） | 后续阶段目标设计（尚未纳入核心包） |
|---|---|---|
| 通道与执行模型 | `generation`、`workflow`（含直接请求同 key 在途唯一与通道级期限）、`interactive`（`followUp`、`steer`、`interruptAndSend`）、`loop` 固定间隔调度 | `workflow` 动态调查计划修订（`plannedInvestigation`）、同轮原位打断续跑 |
| 工具与并发 | 本机与 Streamable HTTP MCP 工具、证据与模型有界投影分离、大参数与大结果不可变附件、`read_artifact`（本对话已终结工具证据）、普通工具批次按 `limits.maxConcurrentTools` 有界并发 | 跨对话附件引用交付、命令前台等待后转后台、工具权限模型自动分类（`permissionClassification`） |
| 受监督委派与通信 | 基于 `delegation` 配置的父子对话创建、有界递归（`maxGeneration`、`maxChildren`）、`observe(wait=true)` 无采样等待与防环检查、同树 `ask` 快照问答与 `send` 安全边界投递、workflow 同阶段多 key 并行调查 | 跨会话通信、脱离父生命周期的独立后台任务 |
| 上下文、压缩与配置 | 分层固定指令、冻结请求预算估算、已闭合范围阻塞压缩、有限配置选项（`channel.configuration`）、`skills` 目录预选固定知识、整棵输入树共享 `maxModelCalls`/`maxToolCalls` 预算 | 按需 `load_skill` 工具、动态经验准备 hook、手动触发压缩与 `backgroundCompactAt` 提前异步压缩、远端 Prompt Cache key/control |
| 时间线、恢复与运维 | 单卷 OS 独占锁、JSONL 原子批次提交、可选按需派生读索引发布、显式 `recover` 两阶段恢复、`interactive`/`workflow` 同文件分支与 `rewind`、`interactive` 空闲显式 `rebind`、静止会话删除 | 多节点分布式写租约、热备份、跨版本 workflow 检查点自动迁移 |
| 观察、计量与反馈 | 输入进度、主轮消息、会话/对话范围 `activity`/`tool`/流式正文与 `reasoning` 预览、已提交响应与冻结上下文预算读取、`providerId/modelId` 逐字段确认用量与缓存覆盖率统计 | 完整诊断 Transcript 导出、跨会话时间窗 `/report` 报表、用户负面反馈分析与审批发布闭环（Feedback，P4 待业务确认） |

按需能力已拆分为四项待实施的共同设计，分别覆盖大结果续读、已压缩历史的检索与可选合成、长尾工具发现和技能发现加载。各方案的契约与三语言验收入口见 [OpenSpec 提案索引](../../openspec/README.md#按需工具技能与历史召回提案)。

## 端到端工作流与核心架构原则

### 1. 持久接纳、幂等去重与三态授权

调用方选择通道、创建或打开 `Session`，并使用 `requestId` 提交业务输入。SDK 在校验输入格式与当前主体权限后，将接纳记录写入该会话的 JSONL 日志，落盘成功后才向调用方返回 `Submission` 凭据。

- **断连与重试安全**：业务执行与调用方网络连接解耦。客户端丢失响应或断线重连后，使用同一 `requestId` 重新提交或查询即可取回原输入状态与最终结果，不会触发第二次模型或工具调用。
- **三态授权复核**：宿主授权回调区分允许（`allow`）、明确拒绝（`deny`）和当前无法确认（`unknown`）。所有新输入接纳入口（普通 `submit`、`steer`、workflow `continueWorkflow`、忙时 `interruptAndSend`）统一检查 `submit` 权限；幂等重提与 `whenIdle` 检查 `read` 权限。模型请求派发前、工具执行前以及结果对外交付前均重新核对当前主体对相关数据源的权限；授权未知时执行侧写入 `blocked` 检查点并暂停派发，待宿主修复后通过显式 `recover` 继续。

### 2. 四类通道的状态组织

SDK 不引入跨通道混用的通用 Task 或脱离会话的后台 Agent，而是按四类通道的推进责任保存最小必要事实：

- **`generation`**：不创建对话历史或工具循环。会话接纳唯一输入后发起单次模型请求，流式输出完成后经通道 `readOutput` 校验，校验通过的结果与完成终态同批落盘。
- **`workflow`**：由宿主程序的 `initial(input)` 和 `advance(checkpoint, context)` 推进。程序可通过稳定 `key` 发起无工具直接模型请求（`context.request`），或创建带独立上下文的单轮调查对话（`context.investigate`）。调查对话通过内置 `end` 工具提交结构化候选，程序核对工具事实（`toolFacts`/`readToolValue`）后显式 `save(checkpoint)` 推进阶段或 `finish(candidate)` 交付最终输出。
- **`interactive`**：围绕单个主对话多轮推进。空闲时 `submit` 直接启动新 `turn`；忙碌时 `followUp` 进入持久队列等待下一轮，`steer` 在当前轮工具批次闭合后的主步边界并入当前轮，`interruptAndSend` 先原子写入当前轮停止决定并待其收尾后以新输入启动下一轮。
- **`loop`**：在同一会话内保存固定间隔调度。首次提交固定输入后立即执行第一轮 workflow，此后按首次接纳时间计算固定节拍（`anchor + k × intervalMs`）触发新轮次。同一会话内轮次不重叠，错过的触发点不补跑，每轮拥有独立 `Submission` 与检查点，不自动继承上一轮对话历史。

### 3. 上下文组装、工具取证与受监督委派

模型请求在准备阶段固定 `providerId/modelId`、有效工具定义、分层系统指令、固定知识与有效历史前缀，并校验完整输入窗口预算（预留输出上限与 `headroomTokens`）。当历史接近窗口上限或触发长度溢出时，运行时在不拆散工具调用与回执配对的前提下，对已闭合的旧历史区间执行一次阻塞摘要压缩。

工具调用遵循“意图落盘 → 权限与参数核验 → 执行并保存原始证据 → 生成有界模型投影 → 提交配对回执”的顺序：

- 原始证据完整保存在日志或不可变附件中，供宿主审计或通过 `read_artifact` 分页读取；进入模型上下文的回执则受字节上限约束，避免单次大查询撑爆上下文窗口。
- 开启 `delegation` 的通道允许在代数（`maxGeneration`）和活动子对话数（`maxChildren`）上限内创建受监督子对话。父对话可通过 `conversation_observe(wait=true)` 在不消耗模型采样许可的情况下挂起等待子对话完成或来信，运行时在接纳等待前执行有向等待图防环检查；同一归属树内的对话可通过 `conversation_message` 执行基于闭合快照的无工具问答（`ask`）或向活动轮投递补充线索（`send`）。

### 4. 停止优先级、时间线分叉与显式恢复

取消决定、执行期限到期与进程关闭遵循严格的提交顺序裁决：

- 取消请求先在日志中持久化停止决定，再等待在途模型流或工具在有限时间内收尾；停止决定一旦落盘，迟到的模型成功响应或工具结果均不能将其覆盖为成功。
- 进程正常 `close` 或意外退出只停止本地内存句柄，保留已提交检查点，不伪造为用户取消。重启后打开或查询会话保持只读，宿主显式调用 `recover` 时先收尾已确定的停止、到期和中断状态，再根据当前 `execute` 权限恢复未完结工作。
- `interactive` 与 `workflow` 在同一会话日志内通过不可变前驱关系维护分支时间线。会话空闲时，调用方可选定完整提交的安全点（`safePoint`）执行 `rewind` 创建新分支并继续推进；原分支冻结保留，历史输入、证据与用量仍可按原分支身份查询。

## 专题章节导航

各专题保留固定章节编号以便跨文档与 OpenSpec 引用：

| 编号与专题 | 位置 | 核心内容 |
|---|---|---|
| [参考交付层](delivery-reference.md) | `design/delivery-reference.md` | 原生 SDK 与外部 HTTP/SSE 适配层的边界、路由与状态码映射参考 |
| [1. 系统边界](runtime/01-system.md) | `design/runtime/01-system.md` | 部署范围、核心对象、依赖方向、装配配置、主体与来源追踪、工具权限与执行门、证据与有界投影 |
| [2. 服务接口](service/02-api.md) | `design/service/02-api.md` | 原生 SDK 操作语义、参考 HTTP 资源与状态码、输入接纳与中断、观察流与生命周期 |
| [3. Channel 定义](service/03-channels.md) | `design/service/03-channels.md` | 四类通道装配与执行接口、分阶段调查规划、四个典型场景落地、固定间隔 `loop` 调度与恢复 |
| [4. Session 存储](runtime/04-storage.md) | `design/runtime/04-storage.md` | JSONL 文件布局、派生读索引、持久化内容分类、原子批次提交顺序、不可变附件与启动恢复过程 |
| [5. 对话执行与委派](runtime/05-conversations.md) | `design/runtime/05-conversations.md` | `Submission` 与 `Turn` 投递状态机、受监督父子委派、有界并发、停止收尾裁决顺序、`whenIdle` 与工具事实读取 |
| [6. 实现验收](validation/06-validation.md) | `design/validation/06-validation.md` | 阶段范围、边界与故障矩阵、实现职责约束、SIGKILL 恢复验证、多语言对齐要求与 IAM 接入边界 |
| [7. 模型接入](runtime/07-models.md) | `design/runtime/07-models.md` | `providerId/modelId` 目录、Chat Completions 流式协议、BYOK 凭证隔离、推理块处理、重试与超时边界 |
| [8. 上下文预算](runtime/08-context-budget.md) | `design/runtime/08-context-budget.md` | 窗口预算与 `headroomTokens`、Token 估算、Usage 归一口径、已闭合范围阻塞压缩、远端缓存目标设计 |
| [9. 反馈改进](service/09-feedback.md) | `design/service/09-feedback.md` | 负面反馈收集、独立事后分析、提示词与领域经验动议、门禁验证与管理员审批发布（P4 候选设计） |
| [10. 异步压缩](runtime/10-convenience.md) | `design/runtime/10-convenience.md` | `backgroundCompactAt` 提前异步摘要计算、安全边界采用与中断竞争处理（后续目标设计） |
| [11. 执行边界](runtime/11-execution-boundaries.md) | `design/runtime/11-execution-boundaries.md` | 核心执行实体职责、Sampler 采样边界、输入采用时机、配额计量标识与 Sideband 辅助采样模型 |
| [12. 对话通信](runtime/12-agent-communication.md) | `design/runtime/12-agent-communication.md` | 同会话归属树内的 `ask` 无工具快照问答、`send` 安全边界消息投递、`observe(wait=true)` 与防死锁检查 |
| [13. Report API](service/13-reports.md) | `design/service/13-reports.md` | 已交付的会话内多范围用量统计查询，以及后续跨会话时间窗与平均耗时报表设计 |
| [14. 执行记录](service/14-observability.md) | `design/service/14-observability.md` | 已提交执行事实读取、未来完整诊断 Transcript 视图边界与宿主可选运行日志回调 |
| [15. 模型上下文](runtime/15-context.md) | `design/runtime/15-context.md` | 请求分层组装顺序、行为护栏、`configuration.knowledge` 技能选择、按需 `load_skill` 目标设计与冻结预算查询 |
| [16. Timeline 分支与 rewind](runtime/16-timeline-branches.md) | `design/runtime/16-timeline-branches.md` | 同文件不可变前驱分支、父子安全点判定、原子 `rewind` 切换、显式续行与分支上下文索引 |
| [17. 模型身份与用量](runtime/17-model-identity-and-usage.md) | `design/runtime/17-model-identity-and-usage.md` | `providerId/modelId` 唯一身份、五项 Token 计数与 `finalFields` 逐字段确认、多范围聚合与缓存覆盖率计算 |
| [18. 异步工具调度](runtime/18-async-tool-scheduling.md) | `design/runtime/18-async-tool-scheduling.md` | 四阶段解耦、上下文四区自动分层（静态提示词资产/工具单点契约/每轮即时变动通知）、实测时延自适应的事件驱动微批合并唤醒、提交合并与档位化回执，以及 TypeScript 实现指导（当前仅 TypeScript 实施） |
| [待排期特性](validation/deferred-features.md) | `design/validation/deferred-features.md` | 暂不纳入当前排期的扩展特性，以及长耗时命令前台等待后转后台的候选设计边界 |
| [参考附录](references/appendix-references.md) | `design/references/appendix-references.md` | Pi Durable、Grow 等外部参考项目的固定源码版本、核实依据与采用边界 |
| [审查记录](references/review-history.md) | `design/references/review-history.md` | 历次架构审查、对抗推演与方案修订记录（历史追溯档案） |
