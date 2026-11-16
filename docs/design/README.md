# Solaris Agent 架构

Solaris 是部署在自有服务器上的 agent SDK，提供 TypeScript、Rust、Python 三种原生实现。

- 同一服务承载 SQL 生成、告警研判、交互式威胁狩猎和固定间隔 loop 等 channel，共用模型接入、工具、权限、上下文和恢复机制。
- 当前以单服务进程持有一个可写卷，session 按 channel 保存为 JSONL，大内容使用不可变附件；卷由 OS 级独占锁保护。

本文描述三种实现共同的系统边界、状态归属和目标架构，不规定源码目录、类/trait 或异步原语。

- 原生实现见 [TypeScript](../../typescript/docs/README.md)、[Rust](../../rust/docs/README.md)、[Python](../../python/docs/README.md)；可验收的当前行为以根 [OpenSpec](../../openspec/README.md) 为准。
- 当前支持范围列于下表；后续设计均须明确标注，不能作为已开放的 SDK 字段。
- 原生拼写可以不同，HTTP 字段和共同语义保持一致。

核心以各语言的版本化包交付。

- 应用通过公开入口提供业务定义和宿主回调，SDK 保持执行状态与提交所有权；内部 Journal、队列和历史投影不构成应用扩展点。
- 应用独立管理业务依赖，通过升级 SDK 包获得核心更新，分支和 worktree 只用于开发隔离。
- 包消费与升级规则见[开发指南](../development.md#sdk-包消费与发布检查)，整体与共同 schema 的版本映射见[根 README](../../README.md#版本与兼容性)。

- P0、P1 固定 workflow、P2 交互和 loop 的 TypeScript 基线验收已归档，之后补齐了 Rust 与 Python；逐语言状态及验证范围见[实现矩阵](../implementation-matrix.md)。
- loop 不增加第四个 MVP。
- 需求和实施范围以 [PRD](../prd/README.md) 与 [MVP 计划](../prd/delivery-plan.md) 为准：P0 持久单次生成、P1 工具 workflow、P2 交互及独立扩展、P3 可选增强。
- 专题中“首版”约束该能力首次实现的方式，不要求第一个 MVP 实现整篇文档。

- 通用执行、权限和恢复合同继续保留。
- 业务示例的字段、枚举、工具名和数值不是已确认产品合同；feedback 的数据结构、API 和审批发布细节整体列为 P4 暂缓，见[待确认清单](../prd/deferred-decisions.md)。
- 源码调研不等于运行验收已通过。

## 当前实现与后续设计

| 已实现 | 当前边界 |
|---|---|
| 四类 channel、固定 workflow、阻塞压缩与 timeline | interactive/workflow 可 rewind；loop 不支持 rewind，动态计划组合尚未交付 |
| 工具权限与受监督委派 | 全局 registeredTools、channel.tools 上限、conversation.tools 交集；configurations 为普通配置，无 role/modelTools 层 |
| 同树等待与 ask/send | 有界递归、原 ToolCall 挂起、防等待环；无独立 task 或脱离父工作的后台执行 |
| 生命周期与运维 | create/open 分工、显式 recover/resume、metadata/list/delete、OS 卷锁、安全边界内的 interactive rebind |
| 当前读取与观察 | 输入进度、消息、activity/tool SSE、真实 reasoning blocks、response/context 与 session usage |
| 配置选择 | 宿主声明有限选项；输入冻结选择，skills目录材料经configuration.knowledge固定，不提供load_skill/preloadSkills |

以下仍是后续设计：steer/interrupt、手动/提前压缩、权限模型分类、工具批次并行、额外内置模型协议、通用hooks、远端缓存控制、跨session report及feedback。

- 各章描述未来机制时须保留这一状态。
- 当前根合同与[审查闭环表](../implementation-matrix.md)记录实际交付。

## 从服务入口到一次工作

channel 定义一类服务的输入、输出和能力范围。

- 调用者选择 channel、创建 session，再用 requestId 提交业务输入。
- 服务器先验证身份和内容，持久接纳后返回凭据。
- 处理过程不依赖原 HTTP 连接；浏览器关闭或刷新后，可以通过同一 session 和输入 ID 查询结果、重新订阅进度。

对象范围：

- session 保存用户归属、配置快照、输入及实际执行记录，是串行提交的范围。
- submission 表示一次已接纳输入，conversation 保存独立上下文，turn 保存其中一轮处理及结果。
- 当前每项外部 followUp 独立启动一个 turn；内部 send 可在原 turn 的安全边界追加补充材料。
- 不存在通用 task 或独立 step，也没有另一套 Agent/Subagent 实例。

四类 channel 怎样开始：

- generation 直接处理一次生成，workflow 保存自己的流程检查点，只有调查需要时创建 conversation；interactive 才初始化一个持续交互的主 conversation。
- loop 在同一 session 长期保存调度与锁定配置；首次外部提交立即启动第一轮，后续由服务按固定间隔生成输入。
- 每轮是独立 submission 和 workflow 检查点，调查 conversation 按需创建，轮间不自动继承历史，不新增 task、run 或轮次实例。
- 模型请求、工具调用和压缩各自保存恢复所需事实。
- 委派归属直接指向创建它的流程或工具调用，停止向下传播，父级等后代收尾；材料访问另查权限。

## 四类 channel 怎样推进

类型差异来自业务控制方式，具体使用过程见 [PRD 场景对照](../prd/README.md#四个使用场景)。有网页或用户发起请求，并不一定需要交互式 channel；需要程序控制的阶段，也不一定需要一个总控对话。同类型可装配多个用途不同的 channel，类型本身不授予工具或数据权限。

| 场景及架构原因 | 执行结构 | 调用方看到的内容 |
|---|---|---|
| NL2SQL 只需一次受约束的转换，选 generation | 唯一输入、直接模型请求和输出校验；无 conversation/turn、数据库工具或修复循环 | 接纳状态、失败原因或完整 SQL 结果；不流出未经校验的 SQL |
| 告警研判需要无人值守地完成整项调查，选 workflow | 程序检查点控制整体推进，仅调查创建 conversation；阶段结果由程序采用 | 固定阶段及结论；启用动态计划后显示计划版本与总数；最后交付报告 |
| 威胁狩猎需要用户持续调整调查方向，选 interactive | 持续主 conversation、turn 与输入队列；专项委派按需开启 | 正文流、持久消息、工具活动与每轮结果；已实现压缩时显示其状态 |
| 固定间隔巡检需要反复运行有限流程，选 loop | 同一 session 保存调度；每轮独立 submission 和 workflow 检查点，调查 conversation 按需创建，不继承前轮历史 | 调度状态及每轮提交的进度和结果 |

告警研判：

- 目标流程先生成计划，再逐阶段调查，最后汇总报告；MVP 先验证固定阶段，动态计划另行交付。
- workflow 的整体上下文保存在 session 的流程检查点中，包括原始目标、计划、已采用结论和证据引用。
- 程序状态与顶层上下文使用同一份记录，不复制一套聊天版计划，也不需要每个阶段后额外调用总控模型。
- 局部回答已经生成，不表示阶段已经通过校验，更不表示整个流程完成。

威胁狩猎：

- 当前通过 followUp 排队进入下一 turn；steer/interrupt 尚未开放，不能从自然语言推断控制动作。
- 需要隔离调查时，conversation_create 从 delegation.targets 选择普通配置，立即返回有独立历史的 child 身份；创建方用 observe 等待状态、ask 查询闭合快照、send 提交补充材料。
- 递归受 maxGeneration 限制，全部 child 仍归创建方监督与收尾，不脱离原输入生命周期。

恢复随执行结构区分：

- generation 找回原请求或结果，workflow 找回原阶段及调查，interactive 找回历史、活动 turn 和队列，loop 找回长期调度与当前轮检查点。
- loop 不重叠执行轮次，也不补跑错过的时间点；显式取消停止后续触发并收尾当前轮，关闭或重启保留恢复。
- 每轮独立检查当前权限、有限期限和预算。
- 四类共用 JSONL 提交、权限检查和有限收尾，但不为了统一接口互相补建执行对象。
- 输入、进度与正文都通过已有观察入口交付，使用 SSE 不表示必须提供聊天正文流。

- 四类 SDK 配置及完整场景见[第 3 章](service/03-channels.md)，loop 合同见[3.5 固定间隔 loop](service/03-channels.md#35-固定间隔-loop)和[loop PRD](../prd/loop.md)。
- 输入去重、队列、HTTP/SSE 和网页恢复见[第 2 章](service/02-api.md)。

## 一次生成发送哪些内容

core 从固定配置和已提交记录准备请求。

- 基础行为规则约束来源和结果表述；channel.instructions 规定共同业务范围；ConversationConfig.instructions 规定当前职责和输出。
- conversation 创建时完成工具选择与入口收紧，固定实际有效工具的名称、描述、schema、顺序及提醒，后续请求不重新筛选。

材料顺序：

- 固定知识放在输入前，动态经验和证据按出现顺序追加。
- 新输入或阶段通常选择一次参考材料，沿原生成准备检查点保存并登记其上下文位置；后续请求继续引用，必要的新增或失效说明加入尾部。
- 材料不冒充用户输入或授权，旧依据不自动变成当前结论。
- 程序仍检查权限、期限、阶段推进和输出，固定工具或缓存命中均不能替代执行检查。

当前技能目录是配置知识来源：

- 宿主通过 configuration.knowledge 声明目录和可选 ID，输入接纳后固定选中的正文及来源，generation 也不会因此获得工具。
- 按需 load_skill、preloadSkills 和动态经验准备 hook 仍是后续设计；不能把它们写入当前配置。

准备完成后，请求、来源及新增材料引用同批保存。

- 重试和恢复沿原快照并重查权限，摘要或 ask 回答也保留原来源限制。
- 压缩只替换允许的旧区间，不删除原记录、不改写计划或授权。
- 启用缓存且 endpoint 支持时，键按第 8.2 节的主体、锁定范围、BYOK、模型及固定内容派生；所有依据相同才跨 session 复用，不合并历史或结果，不增加随机缓存 ID。
- 上下文与 skill 见[第 15 章](runtime/15-context.md)，缓存、预算和摘要见[第 8 章](runtime/08-context-budget.md)。

## 工具、提交和恢复

服务使用本语言普通模块和显式装配，不建设插件系统或 Cordis 式容器。工具、endpoint、hook 和流程函数保留各自接口，由 channel 选择；不增加统一插件协议。

native 与 MCP 工具使用同一执行入口。

- 参数准备、权限检查、实际调用和结果提交有明确边界。
- 外部动作与本地 JSONL 无法原子提交：调用已经发出而结果未保存时，恢复只能依据工具的允许再次执行的声明处理，不能声称远端恰好执行一次。

工具返回后先保存证据，再准备有界的模型结果。

- 最终工具消息只在所属子工作收尾后与终态一起提交。
- 一个工具失败可以成为模型下一步判断的错误结果；turn 或直接处理失败/取消则停止后续工作。
- 串行批次约束业务派发，不阻止其他位置的通用取消收尾。

每次 JSONL 提交是一行完整变更批次。

- 写入确认后才更新内存视图和观察事件；提交结果不明时停止派发，重新打开日志核对。
- 重启恢复检查点和归属，不恢复进程调用栈。
- 首版保证进程中断后的完整记录恢复，不承诺主机断电后已确认写入零丢失。

旧 session 使用自己的配置和内容快照。

- 运行代码缺失、实现不匹配或当前授权无法确认时，相关业务保持 blocked；结构完整时仍允许授权查询和通用取消。
- 已提交终态不会因恢复被重新执行。
- 存储合同见[第 4 章](runtime/04-storage.md)，调度、停止判定及子工作收尾见[第 5 章](runtime/05-conversations.md)。

## 可选能力和观察

- 当前 delegation 配置同时提供生命周期和 ask/send；ask 从目标闭合快照执行一次无工具问答，send 在安全边界消费，均保留来源和原调用身份。
- 提前压缩、权限自动分类和通用 sideband API 尚未开放。

反馈改进：

- 保留独立分析、管理员批准后发布、新 session 使用新内容的方向，当前不实现。
- 具体数据和接口待业务确认，不能从第 9 章候选方案直接生成服务。
- 基础配置快照与恢复不依赖反馈模块或发布系统。

公开观察以原 input/session/conversation 为范围，提供 progress、activity、tool 和内容 delta；response/context/usage 读取原响应、冻结预算及计量。内部执行事实用于恢复，log 由宿主按可选回调收集；尚无完整 transcript 导出或跨 session report API。

## 文档目录

[17. 模型身份与用量](runtime/17-model-identity-and-usage.md)说明已实现的 provider/model 唯一身份、逐字段确认、session 用量和缓存覆盖统计；跨 session report 另行设计。

[16. Timeline 分支与 rewind](runtime/16-timeline-branches.md)描述同文件分支、父子安全点、原子切换、显式续行与上下文索引。对应独立 change，三语言实现及验收按该 change 记录；显式恢复仍沿既有 session 生命周期。

专题保留固定章节号，便于引用。阅读顺序由问题决定，不必按文件编号逐页阅读。

| 路径 | 内容 |
|---|---|
| `design/README.md` | 架构介绍 |
| `design/delivery-reference.md` | 参考交付层（HTTP/SSE 映射，非 SDK 合同） |
| `design/service/` | channel 语义、HTTP、反馈、统计与观察 |
| `design/runtime/` | 权限、执行、存储、模型、上下文、委派与通信 |
| `design/validation/` | 首版范围、故障验收、待定功能和 IAM 缺口 |
| `design/references/` | 源码依据与采用范围、历次审查记录 |

| 专题 | 定义位置 |
|---|---|
| 部署、对象、身份、权限、工具与模块装配 | [1. 系统边界](runtime/01-system.md) |
| Core API、HTTP、输入、SSE | [2. 服务接口](service/02-api.md) |
| Channel 配置与四个场景 | [3. Channel 定义](service/03-channels.md) |
| JSONL、附件、恢复、保留与删除 | [4. Session 存储](runtime/04-storage.md) |
| 输入、turn、委派、并发与收尾 | [5. 对话执行与委派](runtime/05-conversations.md) |
| 首版范围、实现职责、故障测试和 IAM 接入缺口 | [6. 实现验收](validation/06-validation.md) |
| BYOK、当前 Chat Completions 与后续协议设计 | [7. 模型接入](runtime/07-models.md) |
| 缓存、usage、估算与摘要 | [8. 上下文预算](runtime/08-context-budget.md) |
| Feedback、事后分析和审批发布 | [9. 反馈改进](service/09-feedback.md) |
| 提前摘要、等待和安全采用 | [10. 异步压缩](runtime/10-convenience.md) |
| Submission、turn、sampler 与 sideband | [11. 执行边界](runtime/11-execution-boundaries.md) |
| 同 session ask/send | [12. 对话通信](runtime/12-agent-communication.md) |
| 用量与平均耗时查询 | [13. Report API](service/13-reports.md) |
| 内部轨迹读取和运行日志 | [14. 执行记录](service/14-observability.md) |
| 指令、材料、工具提醒和 skill 加载 | [15. 模型上下文](runtime/15-context.md) |
| 暂不实现的能力，包括命令转后台 | [ROADMAP：待排期特性](validation/deferred-features.md) |
| 固定源码与采用边界 | [参考附录](references/appendix-references.md) |
| 已替代规则及修订原因 | [审查记录](references/review-history.md) |
| 参考交付层：HTTP 路由、SSE 事件与状态码映射（非 SDK 验收门，使用方可复制修改） | [参考交付层](delivery-reference.md) |

各专题给出能力实施时的技术合同，验收条目按所选增量使用；范围和待确认状态由 PRD 管理。历史审查保留当时的接口和结论，仅供追溯。架构借鉴 Pi Durable、Grow 和旧 Solaris 的具体机制，不依赖这些项目的运行时或库。
