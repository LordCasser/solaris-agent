# 附录 A. 来源与采用范围

以下记录固定版本的实现事实与采用边界；实际接口以当前正文为准。历次修订另存于[审查记录](review-history.md)。保留原 A 编号便于核对历史引用。

## A.1 来源与证据范围

本设计起于云端多业务 agent 服务的需求：告警研判由程序固定步骤，NL2SQL 只生成语句，威胁狩猎允许持续输入和有限委派。当时的部署约束是自有服务器、Docker、TypeScript、尽量少的外部依赖；现在由三种原生实现遵循共同合同；session按channel保存JSONL与不可变附件，卷锁和索引由各语言按原生机制实现；SQLite并非三语言统一的业务存储前提。

这些约束决定了本文按输入、对话处理、具体调用和流程检查点分别保存事实，不建立公共 Run 对象、通用工作流平台或独立 subagent 调度系统。本文借鉴 Pi Durable 在执行、持久化和恢复上的机制，参考程度以本附录列明的具体边界为准；这不构成依赖或采用 Pi 运行时、库及其代码实现的决定。原始研究中讨论的 Grow 适配方案也不自动成为 Solaris 的实现要求。

源码核实固定于 `earendil-works/pi@9a3ca68bda4db67efc506ec114bffe64635e8569`。原始历史报告还涉及 `4270522473e677ddba7b093caa0064a3df51d459`，二者不混用。当前版本上游仍属实验阶段；此处没有断言它是最新版本。

本轮阅读了源码、manifest、示例及测试断言，没有安装依赖、构建项目、调用模型或执行上游测试。正文中的“已确认”指源码级事实；第 6 章的部署验收仍需实施。下列链接固定提交，不使用浮动 main。

## A.2 核实结论与源码依据

### A.2.1 输入接纳与查询

- [S1 · 输入接纳实现](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/submissions.ts#L161-L241)：已有 requestId 在写入前返回原 submission；不比较新正文。queued 输入撤回与凭据等待也在该模块实现。
- [S2 · Tx 与 Storage 接口](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/types.ts)：`tx.submissionByRequest`、`tx.scanTasks`、`Storage.scanSubmissions`；task 与 submission 使用不同的标识和等待合同。
- [S3 · Harness 查询与创建](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/harness.ts#L242-L375)：inspect 只扫描 queued/placed submission；root 创建时的 agent 与 init 同批提交，已有 root 不覆盖配置。
- [T1 · Submission 测试](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/harness-submissions.test.ts)：82–106 行检查不同正文的相同 requestId 去重；134–201 行检查取消等待与重新取得凭据；204–220 行检查仅提交 task 不自动调度。

对应决定：参考原始凭据与 requestId 首次接纳的语义；Solaris 自行实现 single、认证和宿主互斥，不增加第二份权威请求账本。

### A.2.2 JSONL 与持久性

- [S4 · JSONL 后端](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/storage/jsonl/storage.ts)：278–307 行是提交顺序；507–535 行是回收及其同步；恢复代码校验主标记、已确认辅助数据并处理未完成尾部。
- [S5 · Node JSONL 入口](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/storage/jsonl/node.ts)：入口接收目录，使用 NodeExecutionEnv。
- [S6 · Node 文件操作](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/env/node.ts#L1021-L1077)：append 与 flush 分开；flushFile 调用文件同步，不表示每次 append 都同步。
- [T2 · JSONL 测试](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/jsonl-storage.test.ts)：覆盖追加失败、尾部截断、缺失已确认记录、回收失败等；533–610 行明确检查主日志仅在相应回收路径同步。

对应决定：借鉴完整提交与尾部恢复的边界。Solaris 首版使用每行一个完整批次，不采用 Pi 的辅助文件与回收格式；上面的 fsync 事实只描述参考实现。

### A.2.3 工具选择与权限

- [S7 · Agent 解析](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/agent.ts#L184-L314)：先组合与包装工具，再按配置 tools、callers、modelTools 过滤；缺失扩展可被略过，包装失败会移除目标并报告。
- [S8 · ToolTask](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/tool.ts)：107–198 行是正常执行与恢复；恢复要求已存和当前 replay 均为 safe，跳过 beforeTool 后调用执行函数；385–424 行说明 execute 异常进入 failed 路径。
- [T3 · 工具测试](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/harness-tools.test.ts)：包含参数处理、所选扩展 hook、工具异常和取消时的持久输出行为；它不是 Solaris 授权正确性的测试。

对应决定：借鉴工具包装机制；业务权限、必需包装覆盖和恢复后的撤权检查由 Solaris 负责。Solaris 使用全局 registeredTools 注册、channel.tools 上限及 conversation.tools 选择，单一有效工具集合同时约束 schema 与执行，不提供独立 modelTools。子项能力不与父方执行集合求交，材料来源另按 read 权限检查；不采用 callers 和同名字段变义。

### A.2.4 子对话与固定流程

- [S9 · 前台 subagent 示例](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/22-subagent-foreground.ts#L32-L79)：按 owner 查找已有 child，创建时绑定工具 task，稳定 requestId 提交；通过事务读取子回答。
- [S10 · TaskRuntime 接口](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/types.ts#L170-L240)：conversation handle、受 invocation 约束的提交、task 等待与 entry 可见范围。
- [S11 · Scheduler](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/scheduler.ts)：1453–1473 行处理 completing；1845–1855 行判定取消意图；取消协调遍历所属普通工作并收尾。

对应决定：借鉴既有任务与 conversation 的协作方式；不另建父子任务树或收尾调度器。工具 isError、任务 failed 与 cancelled 分开解释。

### A.2.5 取消、关闭与恢复

- [S12 · Scheduler 的取消和 join](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/scheduler.ts#L289-L414)：open 调整遗留运行状态但不 dispatch；join 通知并等待 invocation；conversation abort 持久标记并等待范围空闲。
- [S13 · Session 关闭](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/session/session.ts#L482-L540)：先关闭接纳和观察，再执行关闭准备和 Storage 关闭。
- [T4 · 生成恢复测试](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/harness-generation-recovery.test.ts)：覆盖重新 prepare、重发已准备请求、处理已提交 partial、恢复退避和 deferred 响应。它不证明远端请求只执行一次，也不是断电实验。

对应决定：参考取消意图、invocation 有效性检查和正常关闭机制，由 Solaris 定义并实现自身合同。有限执行超时与本地收尾由接入代码负责，不能从 join 推导出有界结束。

### A.2.6 版本与发行依赖

- [S14 · 任务版本解析](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/scheduler.ts#L1209-L1280)：缺失定义、当前版本过旧及迁移失败的 blocked 诊断；不检查业务代码内容或知识内容。
- [S15 · Durable manifest](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/package.json)：exports、dist 发布内容、构建命令、Node 最低版本和六项直接运行依赖。
- [S16 · 仓库 manifest](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/package.json)、[Durable 构建配置](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/tsconfig.build.json)：根包为私有 monorepo，声明工作区与构建顺序；Durable 类型解析依赖相邻包的构建产物。
- [S17 · Chord](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/chord/package.json)、[pi-ai](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/package.json)、[pi-codemode](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/codemode/package.json)：传递依赖包含 TypeBox、多个模型 SDK 和 QuickJS WASI。

对应决定：借鉴任务版本机制，并补充部署/知识一致性检查；固定实际采用的部署产物，不把 npm 版本字符串与 Git 提交视作等价证明。不为了按需暴露工具而声称已经裁掉传递依赖。源码中的 manifest 与依赖事实仅用于评估参考实现的边界，不承诺 Solaris 引入这些发行依赖。

## A.3 当前项目的原始分析

| 资料 | 用途与边界 |
|---|---|
| [来源清单](../../sources/manifest.json) | 记录原研究的提交范围与方法；历史“未决定架构”的说明保留为当时状态 |
| [原始讨论摘录](../../sources/discussions/pi-durable.md) | 保留问题演进；部分早期助手正文缺失，已明确留缺，不据此补造历史结论 |
| [从输入到完成](../../research/pi-durable/input-to-completion.md) | 当前固定版本的接纳、模型、工具、取消与恢复调用链 |
| [状态归属与运行控制](../../research/pi-durable/runtime-and-channels.md) | 区分 ownership、waiting 与应用权限 |
| [提示词与扩展](../../research/pi-durable/prompts-and-extensions.md) | registry、hooks、TaskDefinition 与 Document 的真实边界 |
| [Pi 代码组织](../../comparisons/software-engineering/pi.md) | Durable 与 agent-core 的关系、模块和依赖；不是两者串接的架构 |
| [跨项目运行机制](../../comparisons/runtime-mechanisms.md) | 对照不同项目保证，避免把同名对象当作同一机制 |
| [2026-10-12 历史报告](../../archive/reports/2026-10-12-pi-durable-grow-report.md) | 较早版本及 Grow 对照分析，只作历史背景，不覆盖本轮固定源码事实 |

## A.4 旧 Solaris 设计

原始资料位于 `/Users/lordcasser/workspace/projects/solaris/docs/agent-core/`，不在当前仓库中。下面保留源文件定位和采用范围；正文已写出相关机制，阅读架构不需要访问这个本地 checkout。

| 源文件 | 采用的内容 | 未整体迁移的内容 |
|---|---|---|
| `00-thesis-and-layering.md` | 事实记录与上下文、视图分离 | 全部层次术语；不能据此要求 Pi 永久保留所有检查点 |
| `06-delegation-and-capabilities.md` | 实际调用前权限检查、子 agent 范围限制 | 自动审批和临时提权体系 |
| `10-cache-alignment-and-parallel-timelines.md` | 独立子对话、稳定前缀、状态查询不采样 | 完整轨迹坐标与展示布局 |
| `14-decisions-record.md` | 消息级历史、信息请求与主输入分开 | 全量敏感参数展示、全部 sideband 用途 |

旧文档的 channel API 指文件、网络等操作接口；本文 channel 始终指业务服务渠道。不能用旧术语替换本项目的定义。

## A.6 LLM Provider 接入证据

本节沿用 Pi `9a3ca68bda4db67efc506ec114bffe64635e8569` 和 Grow `0a0dd07cd3aa35d39365ae971df8f9b316185c9d`。Pi 文件从固定提交读取；Grow 配置补充核对使用本地仓库 `git show` 读取固定提交，不使用本地较新的 HEAD 替代。所有结论都是静态核对，没有实际供应商调用或新运行的协议测试。

### Pi：协议机制与代码路径参考

- [Models 与 createProvider](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/models.ts)：`MutableModels` 注册 API、`applyAuth`、`streamSimple` 和按 `model.api` 分派。
- [模型、协议与流类型](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/types.ts)：`ApiOptionsMap`、`ProviderStreams`、`Model`、请求选项与 `AssistantMessageEvent`；不同实现对选项的支持并不相同。
- [OpenAI 工厂](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/providers/openai.ts)、[Anthropic 工厂](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/providers/anthropic.ts)、[Google 工厂](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/providers/google.ts)：认证、模型目录与协议实现的实际组合。这些工厂仅用于理解上游组合方式，Solaris 不采用它们的品牌配置或 OAuth 路径；Solaris 的自定义 endpoint 和 BYOK 接入可参考其 provider 组装机制，由项目自身实现。
- [OpenAI Responses](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/api/openai-responses.ts#L195-L228)、[请求重试](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/utils/provider-retry.ts#L100-L132)：SDK 重试关闭，独立 helper 的默认 `maxRetries` 为 0。不能用通用接口注释中的 SDK 默认次数代替这个实际调用路径。
- [兼容配置](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/providers/compat-schema.ts)：工具 strict、消息角色、usage、finish reason 和推理等兼容字段。工具 strict 不是业务最终输出 schema 的统一保证。
- [生成任务](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/generation.ts)：request 阶段重新查找模型、消费流、分类 `length` 结果，以及持久重试；恢复配置检查不能只比较 ModelRef。

### Grow：采用的边界与不迁移的实现

- [ApiBackend 与 SamplingConfig](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/sampling-types/src/types.rs#L864-L918)：三种 wire 协议、base URL、模型名和 env header 映射。
- [SamplerConfig 与 AuthScheme](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/sampler/src/config.rs#L19-L70)、[客户端认证构造](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/sampler/src/client.rs#L629-L679)：协议形状和认证分别配置，env secret 在构造客户端时解析。
- [原始完整调用链](../../research/grow/input-to-completion.md)：第 4 节记录 request task、Responses wire、流归一化、重试和有序事件排空；原文保留各阶段固定源码引用。具体展开以 Responses 为主，不把另外两种后端的分派证据写成全协议验证。
- [工程组织分析](../../comparisons/software-engineering/grow.md)：SamplerHandle、actor、客户端与 shell 的边界。Solaris 采纳责任划分，不移植 Rust actor、内部事件队列或全部恢复策略。
- [Pi 原始调用链](../../research/pi-durable/input-to-completion.md)：第 3.2 节记录从 Durable 到模型 wire 的完整路径，可与 Grow 原始分析对读。

采用结论：协议和流处理机制以 Pi 的固定源码为主要参考，Grow 用于核对配置、流完成及恢复的责任边界；这不承诺依赖 Pi 的协议库或运行时实现。新增 provider 前先验证现有协议是否足够，不预先建设供应商抽象框架。

### Endpoint 范围修订

按项目要求，Solaris 内置 endpoint 类型限定为 Grow 对应的 Responses、Chat Completions、Messages，名称不绑定品牌；全部使用 BYOK。附录保留 Pi 原始协议标识用于定位源码，正文只使用 Solaris endpoint 类型。若增加第四种协议，由部署代码按 Solaris 的 `EndpointProtocol` 接口接入；其设计可参考 Pi `ProviderStreams` 的机制，不新增调度或存储对象。前文原始工厂及其他协议的源码事实保留用于研究，不表示纳入当前产品接入范围。

## A.8 缓存与上下文预算的设计依据

完整事实、公式和固定源码链接见[Prompt cache 与上下文 token 预估](../../comparisons/cache-and-token-estimation.md)。该分析覆盖 Pi Durable、Pi coding-agent、Grow 与 DeepSeek Harness；本节只说明 Solaris 的采用程度。没有运行真实缓存命中或 token 精度测试。

| 来源 | 采用的机制 | 未采用的部分 |
|---|---|---|
| Pi 的协议缓存与有效 usage 锚点 | 缓存字段留在协议边界；前缀改变后不用旧校正；摘要独立请求 | 不引入 Pi 库，不照搬 length/3.5 或 length/4，不承诺关闭远端自动缓存 |
| Grow 的稳定缓存身份、完整请求估值和 usage 口径 | 缓存 key 与本轮请求 ID 分离；工具/schema 参与估算；缓存 token 属于完整输入 | 不引入 timeline 分支体系、native continuation lane 或持续增量压力投影 |
| DeepSeek Harness 的路由校正与输出预留 | 只在匹配输入配置时校正；输入预算扣除实际输出上限；摘要后重新检查 | 不引入 shadow-price 协议，不照搬固定余量；首版不保留业务工具 schema 来优化摘要缓存 |

Solaris 首版选择完整请求粗估加一个非负校正值，冷恢复清空校正；UTF-8 bytes/3 与默认 5%/1024 余量是本项目的初始启发式参数，不是引用项目的实测结果或误差上界。参数须按实际 endpoint 验收，暂不承诺精确计费。缓存字段缺省不阻止普通调用，多模态输入没有估算规则时不接纳。

2026-10-23 对照 Grow 当前源码及模型服务文档后，缓存排布收敛为第 15.1 节的固定内容与顺序追加历史。新增材料引用原生成准备记录；同范围、相同固定配置可派生同一缓存 key。这是 Solaris 的设计选择，不是下列项目提供的完整合同：

- [Grow 请求构建](https://github.com/LordCasser/grow/blob/389e600fd32540e4710a1e2d465afe66b306dd55/crates/codegen/chat-state/src/actor/request_builder.rs#L26-L69) 从已提交有效历史取消息，并将新记忆材料保存后追加；其[缓存键](https://github.com/LordCasser/grow/blob/389e600fd32540e4710a1e2d465afe66b306dd55/crates/codegen/chat-state/src/actor/request_builder.rs#L247-L279)包含 timeline 身份、分支及 continuation epoch。Solaris 借鉴先保存、后引用及稳定请求的原则，不采用这些身份字段，也不声称 Grow 使用跨 session 的配置缓存键。
- [OpenAI 缓存文档](https://developers.openai.com/api/docs/guides/prompt-caching)强调历史和工具定义稳定；缓存键在不同模型中承担路由或计量分组等不同作用。Solaris 只在已确认支持的 endpoint 发送，不将其当成恢复、权限或命中保证。
- [Messages 缓存文档](https://platform.claude.com/docs/en/build-with-claude/prompt-caching)说明工具、system、messages 的前缀关系，以及固定内容边界和增长历史边界的差别。Solaris 由协议实现设置缓存标记，不在 core 统一硬编码 wire 顺序或标记数量。
- [DeepSeek 缓存文档](https://api-docs.deepseek.com/guides/kv_cache/)说明前缀匹配、请求边界及共同前缀形成缓存的条件；重复输入不保证每次命中，输出也仍是新生成。Solaris 不缓存业务结果或为缓存创建长期主对话。

上述在线文档会更新，协议能力须按实际 endpoint/model 验收；未测量 Solaris 的命中率、时延或费用收益。缓存分项保留在原 attempt usage 中，首版 report 范围不扩大。

## A.9 Feedback 与结构化约束的采用范围

本轮已读取用户补充的两份完整讨论：[一致性与反馈学习](../../sources/discussions/feedback-consistency-original.md)、[结合《黑板之外》重新分析](../../sources/discussions/feedback-blackboard-original.md)，原样保留于 sources。原会话读取接口仍只返回助手内容引用，补充文本解决了这两份答复的来源缺口。它们是设计讨论，不把其中引用占位符、建议阈值或未核实的外部主张当成研究证据。

Harness² 固定源码、文章附件和分析范围见[来源分析附录](../../comparisons/channel-improvement.md#附录-a-来源与核实范围)。源码版本仍为 `1cfe254e8d25b15f37048c3730134686abe60335`；本轮复核其 experience 提示中的条件、依据、混杂归因和不产出经验约束，未运行其测试或复现实验。

| 来源中的约束 | Solaris 采用方式 |
|---|---|
| 决策不同于自然语言措辞，行为不同于威胁和处置 | 事件输出按业务维度记录，证据与缺失材料可追溯；版本由服务补充，SQL 保留独立输出 |
| 一条反馈可同时纠正事实、结论和过程 | 原文先保存，事后拆分归因；实体事实核实与一般方法改进分别处理 |
| 范围匹配还需要证据有效 | 经验保存 scope、conditions、requiredEvidence、exceptions、sources、validity；条件未知不视为成立 |
| 反事实与回归约束泛化 | 同时检查等价变换、关键事实变化、不确定性、范围反例和历史退化；预期关系不能由提议者自证 |
| 用户反馈存在，不等于其事实或泛化已成立 | 模型只提动议，管理员依据原材料和验证记录批准；允许不产出或拒绝改动 |
| 存储不是强制推理结构 | 原 JSONL 提供 transcript，不增加共享黑板或事实图执行引擎 |
| Harness² 经验需要可说明的改动与依据 | 保留具体差异、来源和不确定性；不把被选中或单次成功当作改动有效的证明 |

未引入原文提出的独立 Consistency Guard、Feedback Generalizer、通用 Scope Predicate、三个记忆服务、在线历史案例检索和自动代码修改。条件使用 channel 的有限字段与普通函数，不执行模型生成的表达式。98%/95%/1% 等数字保留在原文，正式门槛需按真实业务数据确定。

当前采用的是[第 9 章](../service/09-feedback.md)的统一负面反馈 API、独立内部分析 session、受限文本动议及管理员审批发布。它收敛了早期独立离线命令方案；可共享 core，不增加业务父任务下的后台 subagent。提示词/经验按不可变版本发布，旧 session 锁定实际内容，代码依赖不匹配仍阻止恢复。

引入反馈设计时检查了作者与 ID 作用域、更正撤回、基础版本冲突、发布与创建并发、旧 session 及未来子对话的内容锁定。后续审查将批准与发布合并，取消自动补登记，并分离发布记录与反馈日志；当前合同以正文和 A.10 为准。

## A.11 Channel 类型、Web 反馈与动态计划

本轮将当前合同统一为 generation、workflow、agent 三类；下述为当时的修订记录，后续简化以 A.12 及正文为准。此前 single/multiple 与固定取证流程仅是设计演进背景，当前定义以第 3 章为准。动态计划、阶段完成条件、SDK 定义函数及公开进度是 Solaris 的设计，不宣称上游已有相同业务接口。

Web 观察参考以下实际源码（静态读取，未启动或运行上游测试）：

- Pi Durable Cloudflare，快照 `dcb56ce2d174babb3f00112ac5b8cd597e58ab45`：[session.ts](https://github.com/earendil-works/pi-durable-cloudflare/blob/dcb56ce2d174babb3f00112ac5b8cd597e58ab45/src/session.ts)、[protocol.ts](https://github.com/earendil-works/pi-durable-cloudflare/blob/dcb56ce2d174babb3f00112ac5b8cd597e58ab45/src/protocol.ts)。参考连接快照、会话观察和任务活动分离；Solaris 保持 HTTP 命令与 SSE，不引入其 WebSocket 或 Cloudflare 运行时。
- agegr/pi-web，快照 `e533d9b3975f8a74b378d5007c92fdf4d15d3fba`：[agent-event-stream.ts](https://github.com/agegr/pi-web/blob/e533d9b3975f8a74b378d5007c92fdf4d15d3fba/lib/agent-event-stream.ts)。参考先安装观察再提供快照，以及慢客户端断开后重新取得状态。其 coding-agent RPC 进程恢复不能作为 Solaris 持久任务恢复的依据。
- Pi Durable 的阻塞/后台摘要、边界应用与恢复见[压缩源码分析](../../research/pi-durable/context-and-compaction.md)。Solaris 的当前压缩范围以第 8、10 章为准，包括可选提前异步压缩；它与 ROADMAP 中的后台命令执行不同。coding-agent 手动压缩先 abort 的行为不作为本项目手动压缩合同。

交叉审查修正：阶段串行、阶段内部委派并行；修订只发生在阶段与子工作收尾之后；阶段 ID 的累计上限防止反复删增绕过预算；角色 child 按工作终结释放活动名额；计划和阶段结果保存为流程检查点，不增加阶段调度器。反馈分析归入简单 workflow，不因需要读取长材料而突破 generation 的无工具约束。手动压缩保存自己的检查点，使用同一 session 日志，独立操作 ID 不占用业务输入编号。

## A.13 辅助能力的来源与采用范围

本节保留来源事实，采用范围按当前正文说明；旁路问答、回顾、标题暂不实现。以下为源码核对，不是 Solaris 运行验收。

| 来源事实 | Solaris 的选择 |
|---|---|
| Grow sideband 冻结来源及采样条件，单次无工具调用，结果不自动进入主对话；未完成请求重启后取消 | 借鉴输入输出隔离；当前服务摘要、ask、权限分类，检查点由各用途保存，恢复合同按正文 |
| Grow 提前压缩与前台并行，采用时核对来源区间并保留新增尾部；硬阈值可等待已有摘要 | 借鉴范围校验与等待同一摘要；压缩有自己的具体记录，不增加 actor 或通用 task |
| Pi Durable 压缩保存选择范围和摘要阶段，后台结果在安全边界采用；恢复可能重发未完成调用 | 借鉴候选先保存、采用另检查；不移植 inbox 或任务运行时，Solaris 的硬阈值等待是自己的设计 |
| Grow 标题有独立辅助调用和采用过程 | 记录用途，暂不实现，不预建调用或恢复合同 |

固定源码：

- [Grow sideband](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/sideband.rs)、[后台压缩](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/compaction.rs)、[JSONL 恢复](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/storage/jsonl/mod.rs)。
- [Pi Durable compaction](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/compaction.ts)。
- 本地逐段分析：[Grow 控制与 sideband](../../research/grow/control-and-sideband.md)、[Grow 上下文压缩](../../research/grow/context-and-compaction.md)、[Pi Durable 上下文压缩](../../research/pi-durable/context-and-compaction.md)。

提前压缩不阻塞预算仍允许的普通回答，但 child 结束前必须取消并收尾自己的压缩。ask 和权限分类保存于原工具调用，恢复分别按第 12、1.7 节；不把 Grow 临时 sideband 中断后的处理直接套到全部用途。

## A.14 Sampler、Turn 与 Step 的事实对照

这些名称没有跨项目统一的生命周期，不能只按名称映射 API。

| 项目 | 源码边界 | Solaris 的采用范围 |
|---|---|---|
| Pi agent loop | turn_start/turn_end 围绕模型及其工具批次，循环内可以多次出现；一次用户请求不必只产生一次此类 turn | 借鉴完整模型响应与工具批次边界，不新增 step 实体；turn_end 不直接作为外部输入完成事件 |
| Pi Durable | submission 表达输入，generation/tool task 保存执行与恢复事实 | 借鉴输入接纳与执行分离；不采用通用 task。Solaris 用 turn 汇集同轮多条输入，具体请求/工具另存事实 |
| Pi ModelRuntime / streamFn | 将模型流调用边界与 agent 循环分开 | 采用普通采样函数的职责分离，不迁移完整运行时 |
| Grow | turn 内有多个 step；采样经 SamplerHandle，sampler 请求任务拥有调用尝试与重试循环 | 借鉴连续交互、模型调用与尝试的边界；Solaris 不设 step，重试由原请求记录控制，sampler 只执行一次调用 |

固定源码与分析：

- [Pi agent-loop.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/agent/src/agent-loop.ts)、[ModelRuntime](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/model-runtime.ts)。
- [Grow turn sampling](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/turn/sampling.rs)、[turn](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/turn/mod.rs)、[sampler request task](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/sampler/src/actor/request_task.rs)。
- 本地分析：[Grow 输入到完成](../../research/grow/input-to-completion.md)、[Pi 输入到完成](../../research/pi-coding-agent/input-to-completion.md)、[Pi Durable 输入到完成](../../research/pi-durable/input-to-completion.md)、[机制比较](../../comparisons/runtime-mechanisms.md)。

当前设计区分模型结果、工具批次闭合、摘要采用和 turn 最终提交。turn 记录实际对话处理，submission 只保存输入；requestRef/attempt 标识调用和重试。generation 直接生成，workflow 按检查点使用单次请求或调查对话。此为 Solaris 根据三类场景作出的取舍，不是对以上项目存在同样接口的断言。

## A.16 Agent 通信与待排期特性

按本轮范围调整，用户旁路问答、简短回顾和自动标题保留为有价值的候选特性，暂不实现，排期待定。此前方案保存于[待排期特性](../validation/deferred-features.md)，不预建其 HTTP 路由或恢复分支。异步压缩保留；内部通信按第 12 章实现。

| 来源 | 已核对的事实 | 本项目采用范围 |
|---|---|---|
| Grow 固定快照 | ask_parent/ask_subagent 使用目标固定上下文做无工具问答；send 有接收凭据及安全边界 | ask 的快照问答与 send 的接纳/消费分离；扩展为同 session 授权父子/兄弟，未采用跨进程 peer IPC 或强制打断 |
| Pi Durable 示例 23 | 示例以持久 Reporter 向 child 提交输入并回报，稳定请求 ID 避免重复接纳；包含后台子 agent | 借鉴持久去重与归属；不复制后台 Anchor/Reporter，不让通信创建第二个业务 submission |
| Codex 当前源码 | send_message 使用 QueueOnly；提示定义将消息与启动新 turn 的 followup_task 分开 | 借鉴发送消息不等于启动任务；不照搬完整多 agent 工具集合，也不声称 Codex 提供相同 ask 协议 |

参考来源：

- [Grow coordination](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/coordination.rs)；父子路由和 send 接收证据见[既有逐段分析第 7 节](../../research/grow/authority-and-channels.md#7-消息问答steerpeer-是不同通道)。
- [Pi Durable 后台子 agent 示例](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/23-subagent-background.ts)，是应用示例，不是 core 内置的通信产品 API。
- [Codex send_message handler](https://github.com/openai/codex/blob/main/codex-rs/core/src/tools/handlers/multi_agents_v2/send_message.rs)、[多 agent 提示定义](https://github.com/openai/codex/blob/main/codex-rs/prompts/src/model_messages/multi_agent.rs)。2026-10-22 读取 main；这是移动引用，不作为固定版本或持久恢复保证的证据。

本轮对抗性检查覆盖：父等子时反向 ask、兄弟互问、模型许可为 1、send 与最终回答竞态、接纳后重启、消费与压缩并行、目标结束及权限撤销。ask 使用发送方工具调用记录，无新的等待边；send 绑定目标原 turn，终态前处理待收消息，不重开 child。上述为设计推演和待实现验收，尚未运行故障测试。

## A.17 Sideband 分层与 Send 插入边界

本轮按明确的设计要求，将底层 sideband 与用户旁路问答产品功能分开。当前 sideband 有 conversation（完整有效上下文分支）和 explicit（仅指定材料）两种准备模式；这是 Solaris 的接口约定，不声称 Grow 使用相同名称的二值枚举。ask 采用前者，压缩采用后者；此前第 12 章按公开消息选取有限材料的 ask 方案被替换。

Grow 固定源码的 SidebandRequest 保存用途、来源、预算与路由，实际请求不允许工具，结果不自动进入主会话 Surface；用途侧分别准备输入并采用结果。依据见[既有分析](../../research/grow/control-and-sideband.md#2-sideband-不是子-agent也不是无账本的辅助-api-调用)。Solaris 保留这一分工，用具体请求、工具或压缩记录保存检查点，不复制独立 sideband 账本或运行时。

[Grow notification_drain.rs](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/notification_drain.rs) 中接收先持久记录，消费保存带来源的 AgentMessage；控制门与消费记录约束并发，interrupt 是另一路可选行为。Solaris 内部 send 采用先接纳、在模型/工具批次闭合后消费，映射为带内部对话来源的 user entry；它不触发外部用户的明确 interrupt 控制；不是把 agent 当成真实用户或扩大授权。

验收补充：完整上下文包含旧摘要、有效历史和固定指令；预算不足不得静默截断或改模式；ask 分支不写回目标；压缩只有采用提交改变上下文；send 在模型输出或工具批次中到达时排队，不能拆开工具配对。实现故障测试仍待执行。

## A.18 摘要结构与可选权限分类

本轮将[Grow 调研结论](../../comparisons/grow-compaction-and-permission-sideband.md)落实到第 8.5 节摘要结构及第 1.7、3.1 节权限分类配置。以下是 Solaris 的采用决定，不表示运行测试已通过。

- 摘要采用五节调查结构，保留来源、事实/推测、证据、已完成动作及未决问题；不照搬 Grow 九节 coding 模板、500 字符门槛、截断接纳、两层缩区重试或 AutoContinue。
- 权限分类使用 sideband explicit，真实业务输入与模型/工具/agent 消息分开取证。Grow child 判断使用真实用户来源上下文的做法支持这一选择，不把“父上下文”误写为完整对话复制。
- channel 的 permissionClassification 缺省关闭，模型及需检查工具显式配置。硬权限先检查；分类只能收窄本次允许执行的范围，不能提升能力。
- 分类由原工具 callRef 的记录承载，不设置新的 agent、等待图或永久许可。Solaris 固定两次分类调用总额度与最多 60 秒期限；无效输出直接 unavailable，不沿用 Grow 的格式纠正重试。
- 恢复时重新检查权限；旧 allow 不提供跨 invocation 执行许可。原工具有未知副作用时仍先按安全重放规则处理。

源码和限制见上述调研文档；本轮新增验收记录在第 6.4.9 节。IAM 集成仍是单独的未解决项，自动分类不能替代它。

## A.31 工具边界与验证机制

本轮将六项机制并入原有章节：工具结果与受限附件读取（1.9）、批次串并行（5.4）、MCP 连接绑定（1.4）、工具作者接口（1.8）、hook 顺序与资源清理（1.4）、故障测试夹具（6.3）。以下是参考事实与采用范围，不表示依赖这些项目的运行时或代码。

| 来源与已核实事实 | Solaris 的采用范围 |
|---|---|
| [Pi Durable 工具类型](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/types.ts) 区分模型输出、结构化结果及展示信息，并提供输出限额和调用绑定接口 | 区分证据、模型投影与公开展示；使用普通工具定义及受控上下文。不引入 code mode、动态 addTools 或 ToolControl |
| [Pi Agent 工具循环](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/agent/src/agent-loop.ts) 在存在串行工具时将整批串行，按原顺序整理结果 | 采用整批选择规则，在现有任务列表保存顺序；这是 Pi Agent 的参考事实，不混称为 Durable 调度实现 |
| [Codex 并行执行](https://github.com/openai/codex/blob/fb0781b9eee6d2da741b984bed9dde95834d909d/codex-rs/core/src/tools/parallel.rs) 依据 supports_parallel 区分共享和独占执行；[工具结果](https://github.com/openai/codex/blob/fb0781b9eee6d2da741b984bed9dde95834d909d/codex-rs/core/src/tools/context.rs) 保留原始 MCP 结果并裁剪模型载荷 | 参考能力声明和结果投影的分离，不引入读写锁；MCP 只读提示不自动赋予并行或安全重放能力 |
| [Grow 工具接口](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/common/tool-runtime/src/tool.rs) 将类型化参数、结果与统一调用入口连接 | 各语言用原生类型帮助工具作者表达参数与结果，外部 JSON 仍做运行时校验；不照搬参考项目的模块或执行模型 |
| [Grow 调用许可核验](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/tool/dispatch.rs) 检查动作参数、执行代次与 MCP 客户端绑定，旧绑定不能继续派发 | 在已有执行门核验连接实例及内存代次，权限分类同样绑定实际目标；不建立独立持久许可系统 |
| [Cordis 资源生命周期](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts) 处理依赖使用者与资源清理的先后关系 | 宿主登记关闭函数，按创建依赖反序释放；不采用 Fiber、依赖注入容器或热更新框架 |
| [Pi Durable 一致性测试入口](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/testing/index.ts)、[Grow 可控持久化确认](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/persistence.rs)、[Codex 可控 SSE 片段](https://github.com/openai/codex/blob/fb0781b9eee6d2da741b984bed9dde95834d909d/codex-rs/core/tests/common/streaming_sse.rs) 分别提供存储合同、手动确认及流事件时序的测试方式 | 在测试中控制时钟、写入确认、模型事件和工具完成顺序，同时验证真实 JSONL；不增加生产测试总线或公共测试 SDK |

本地研究依据包括 [Pi 工程机制比较](../../comparisons/software-engineering/pi.md)、[Grow 工程机制比较](../../comparisons/software-engineering/grow.md)、[Pi Agent 执行链路](../../research/pi-coding-agent/input-to-completion.md)、[Grow 授权与通信](../../research/grow/authority-and-channels.md) 和 [Cordis 生命周期历史](../../research/cordis/core-lifecycle-history.md)。Grow 与 Codex 的事实按上述提交核对，不按本地当前 HEAD 推定。

hook 顺序、结果检查点、附件读取合同与恢复时的具体收尾规则是 Solaris 在既有权限和持久化约束下的设计决定，不声称上游提供相同合同。原生结构化输出、工具按需发现仅记入[待定功能](../validation/deferred-features.md)，不预建配置或接口。本轮只修改设计文档；源码阅读和文档检查不替代第 6 章的实现验收。

## A.34 上下文分层与工具提醒

[Grow PromptContext](https://github.com/LordCasser/grow/blob/389e600fd32540e4710a1e2d465afe66b306dd55/crates/codegen/agent/src/prompt/context.rs#L97-L155) 将 mandatory core/audience 与角色内容分开；角色渲染使用已确定工具名称的 renderer，Full 只省略可选标准指导。[工具最终装配](https://github.com/LordCasser/grow/blob/389e600fd32540e4710a1e2d465afe66b306dd55/crates/codegen/tools/src/registry/types.rs#L988-L1114)统一生成公开名称、参数映射、描述和 schema；其[逐 step 筛选](https://github.com/LordCasser/grow/blob/389e600fd32540e4710a1e2d465afe66b306dd55/crates/codegen/shell/src/session/actor/turn/sampling.rs#L789-L860)仍可改变模型可见工具。Solaris 借鉴名称与定义的一致来源，但在 conversation 创建时固定最终工具与提醒，不采用运行中角色切换、Full/Extend、逐 step 动态工具列表或通用模板管理框架。较早版本的原始研究见 [Grow 提示词与插件](../../research/grow/prompts-and-plugins.md)。

[Pi Durable agent.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/agent.ts) 按扩展顺序组装 sections，过滤工具并追加 conversation instructions。Solaris 采用明确顺序与实际工具选择一致的原则，不采用同名覆盖、动态 addTools 或通用 section wrapper；原研究见 [Pi Durable 提示词与扩展](../../research/pi-durable/prompts-and-extensions.md)。

第 15.1 节的 channel 公共指令、角色输出边界、材料追加及恢复合同是 Solaris 的设计决定。channel.instructions 不自动扩大第 9 章允许发布的目标清单；只有显式登记的文本位置可由审批发布修改。固定片段无法正确装配时拒绝创建，不采用空 system 或原模板文本继续执行的降级方式。模型遵循提示词的效果仍需样例验证，安全和完成条件继续由执行检查承担。上述 Grow 事实来自本地固定提交的源码阅读，未执行模型或运行时测试。

## A.35 上下文审查与显式 Skill 加载

本轮核对本地 Grow 检出 `bfd5001bd2b74e4fbc8ff7863b00e88e0445cbda`，及 2026-10-21 的修复 `20aeb0e3318c294b0525642f7a5f94da4fba1b42`。远端提交链接读取失败，以下事实来自本地源码与历史差异，不声称已核实远端最新版本或重跑测试。

- [load_skill 工具](/Users/lordcasser/workspace/projects/grow/crates/codegen/tools/src/implementations/grow_build/load_skill.rs)：以精确目录名称选择 skill，可选读取包内 resource；返回实际正文，描述明确禁止通过此工具执行脚本及绕过拒绝。
- [SkillLoadItem 与协议投影](/Users/lordcasser/workspace/projects/grow/crates/codegen/sampling-types/src/conversation.rs)：保留输入/调用身份、来源、参数及正文；上述修复涉及模型触发结果和历史投影不丢失、不重复。
- [角色预装路径](/Users/lordcasser/workspace/projects/grow/crates/codegen/agent/src/prompt/skills.rs)：显式解析预装名称，禁用项不会回退为另一同名包。
- [加载与历史恢复合同](/Users/lordcasser/workspace/projects/grow/openspec/specs/session-timeline/spec.md)：区分准备事实、提交后的上下文贡献和历史读取；原正文快照用于恢复，不重新执行加载。规范和测试存在不等于本轮验证已通过。

Solaris 采用独立只读加载工具、来源保存、正文快照及单次上下文贡献，不采用用户斜杠命令、Runtime Step、合成历史工具调用或完整 SkillManager。首版没有参数展开与执行环境；preloadSkills 明确表达无工具角色所需正文，load_skill 只向当前对话返回材料，不动态扩权。它与待定的“工具按需发现”不同：工具 schema 仍在 session 中冻结。

审查同时修正分层顺序不等于权限优先级、材料不得提升为系统指令，以及 hook 不应先任意修改保护层再尝试语义复核的问题。固定规则由 core 组装，输出格式由具体角色承担；当前 turn 内 skill 正文保留与超限失败是 Solaris 的取舍，不归因于 Grow。仅更新文档与验收条件，未写实现代码。


## A.36 命令转后台与跨 step 执行

本轮依据本地 Grow 检出 `389e600fd32540e4710a1e2d465afe66b306dd55` 阅读源码，未运行进程故障测试。候选设计集中在 [ROADMAP](../validation/deferred-features.md#命令前台等待后转后台)，暂不实现，不改变首版合同。

| 已核对的 Grow 行为 | Solaris 的候选边界 |
|---|---|
| terminal 执行器保留原进程，转后台时唤醒前台等待方；Bash 返回后台任务回执 | 借鉴工具回执与命令终结分离，候选允许跨模型请求；不预设部署提供 Bash |
| 原工具调用写入普通 tool_result；完成通知在采样边界加入当前 turn，空闲时也可以开启后续 turn | 借鉴回执闭合和边界消费；不采用跨 turn 自动唤醒 |
| 查询结果与通知通过消费记录协调；等待超时或接收方退出时清除错误的已等待标记 | 保留持久交付和去重要求，不把查询超时当成结果已消费 |
| 转后台时进程超时改为后台上限；交互取消可保留后台命令，部分路径支持归属转交 | 不采用这些生命周期规则；期限不延长，仍归原 turn，父级停止沿原归属收尾 |
| 受控 runtime 挂起收尾命令，保存 completed/interrupted 证据；中断操作不自动重放 | 借鉴证据恢复，不宣称 shell 进程可跨重启原地续跑；异常崩溃仍适用未知结果规则 |

固定源码参考：

- [终端进程转换和等待交付](https://github.com/LordCasser/grow/blob/389e600fd32540e4710a1e2d465afe66b306dd55/crates/codegen/tools/src/computer/local/terminal.rs)、[Bash 回执](https://github.com/LordCasser/grow/blob/389e600fd32540e4710a1e2d465afe66b306dd55/crates/codegen/tools/src/implementations/grow_build/bash/mod.rs)。
- [工具结果及消费确认](https://github.com/LordCasser/grow/blob/389e600fd32540e4710a1e2d465afe66b306dd55/crates/codegen/shell/src/session/actor/tool/result.rs)、[通知接纳和消费](https://github.com/LordCasser/grow/blob/389e600fd32540e4710a1e2d465afe66b306dd55/crates/codegen/shell/src/session/actor/notification_drain.rs)、[采样边界](https://github.com/LordCasser/grow/blob/389e600fd32540e4710a1e2d465afe66b306dd55/crates/codegen/shell/src/session/actor/turn/mod.rs)。
- [取消](https://github.com/LordCasser/grow/blob/389e600fd32540e4710a1e2d465afe66b306dd55/crates/codegen/shell/src/session/actor/tasks_cancel.rs)、[受控挂起](https://github.com/LordCasser/grow/blob/389e600fd32540e4710a1e2d465afe66b306dd55/crates/codegen/shell/src/session/actor/suspension.rs)。


## A.37 HTTP 资源与方法语义

方法的安全性、幂等性及响应码依据 [RFC 9110 第 9 章](https://www.rfc-editor.org/rfc/rfc9110.html#section-9)和[第 15 章](https://www.rfc-editor.org/rfc/rfc9110.html#section-15)。GET 读取、PUT 固定 URI、POST 处理请求，以及 201/202 的含义来自该标准；具体资源路径、业务 ID 去重、首次接纳与重复提交的响应约定由 Solaris 定义，不能从 POST 方法本身推导幂等性。

第 2 章是当前业务 HTTP 合同，第 9 章补充可选管理资源。手动压缩、取消和审批视图分别来自已有压缩记录、停止记录和发布/拒绝事实；这些路径不要求新增通用操作数据库、REST 框架或持久状态机。HTTP 身份检查仍映射到现有权限入口，路径变化不改变工作归属和 session 恢复规则。

## A.38 本次概念取舍

本次调整依据前述 Pi Durable 输入接纳/调用恢复、Grow turn 内持续交互及工具批次的既有源码分析，没有新增源码核验结论。Solaris 不把某项目的对象名作为必须保留的层次：submission 保存输入，conversation 保存上下文，turn 保存一轮处理中多个输入的成员和结果。generation 和 workflow 无须使用 turn；通用 task 和独立 step 从首版移除。

明确 interruption 是调用方针对既有输入和活动 turn 的程序指令；内部 send 仅在安全边界消费。child 与初始输入/turn 原子创建、具体调用引用、以及同 turn 多输入的结果归属属于本项目合同，不声称与上游 API 相同。未来独立命令生命周期是否称 task 留在 ROADMAP，首版不预建。验收仍待实现。

## A.39 P1 的 MCP 和参数校验依赖

2026-10-23 的 TypeScript 历史实现使用 [MCP 官方 TypeScript SDK](https://github.com/modelcontextprotocol/typescript-sdk) 的 `@modelcontextprotocol/client` 2.3.1，以及 Ajv 8.20.0。该语言的具体版本和传递依赖以 typescript/package-lock.json 为准；当前原生实现细节见 [TypeScript 文档](../../../typescript/docs/architecture.md)。MCP 仅启用 Streamable HTTP、显式凭证及文本/结构化结果；工具 schema 核对、当前授权、可能执行标记和结果恢复由 Solaris core 负责，SDK 本身不提供业务动作恰好一次保证。

P1 使用可控 HTTP MCP 服务验证协议与调用边界，使用 SIGKILL 验证工具、证据和阶段检查点；这些测试不代表业务 MCP 联调或真实告警正确率。记录见[开发文档](../../../typescript/docs/development.md#本地验证记录)。
