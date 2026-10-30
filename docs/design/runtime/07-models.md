# 7. 模型接入

[provider/model 身份](../../../openspec/changes/archive/2026-10-27-use-provider-model-identity/proposal.md)已在三语言实现。模型选择统一使用完整 providerId/modelId，wire 名独立配置；下文 endpoint 表示接入地址或协议边界。协议等其余目标仍按明确交付范围判断，当前内置 Chat Completions。身份与计量决策见[第 17 章](17-model-identity-and-usage.md)。

## 7.1 接入入口

模型调用来自 generation、workflow 的直接请求、interactive turn、workflow ask 或上下文压缩；channel 通过完整 provider/model key 选择已注册配置。权限分类模型调用不属于当前交付。

一次调用分三步：

1. 调用方准备模型引用、上下文和采样设置，完成第 8 章的输入预算检查，保存请求检查点后才发起调用。
2. sampler 检查当前授权、申请全局许可，按 provider 的显式协议类型选择协议并解析当前 BYOK，执行一次请求。
3. 调用方在 sampler 验证流完整结束后保存结果或有限重试；业务生成决定回答或创建工具，摘要和 ask 按各自合同处理。

以下说明协议边界；实际语言类型见各 SDK，尚未实现的推理及额外协议字段仍是目标设计，不透传供应商原始事件：

当前三语言的内置协议均为 Chat Completions。TypeScript `ModelEvent` 只有 `delta`、`usage`、`result` 三种；错误通过抛出的 `ModelError` 等异常返回，不是事件分支。请求只调用一次协议发送，core 按已保存 attempt 处理有限重试。`reasoning_content` 已作为 `reasoning` block 接入，公开 block 仅有 `{type, text}`，没有 signature 或 opaque metadata 字段。其他协议、事件字段和消息元数据属于未来扩展。

`ModelRequest` 包含 provider、wire payload 和本次解析的认证数据，仅存在于请求内存中。每次调用经一个完整 `result` 或抛出异常结束；无终态断流也按失败处理。协议本身不提交业务结果，由原 turn 或单次处理路径校验保存。

TypeScript 当前事件形状如下：

| 事件 | 语义 |
|---|---|
| `delta` | 一个文本或 reasoning 内容片段，不代表可提交结果 |
| `usage` | 同一 attempt 的累计用量快照及可选 `finalFields` |
| `result` | 完整文本、内容 blocks、结束原因、工具调用和可选用量 |

认证、上下文溢出、限流、传输、参数和取消等错误由协议抛异常，core 按错误码及原用途处理。对外 SSE 的事件合同见根规格，不等同于供应商原始 SSE。

TypeScript `ModelMessage` 保存 role、content、工具调用配对和有序 `text`/`reasoning` blocks；block 只有 `type` 与 `text`。当前实现不暴露 reasoning signature、消息 metadata 或任意供应商原始事件，也不把它们作为跨请求恢复字段。

冻结请求保存模型 key、wire payload、工具定义和输出上限；凭证只在发送前解析到内存请求。当前协议没有 cache-control/cache-key 配置。协议保持消息、内容块、历史和工具定义的稳定转换；delta 不表示工具参数合法，result 才包含完整工具调用。Usage 口径见[第 8.3 节](08-context-budget.md#83-usage-口径)，逐字段确认使用第 17 章的 `finalFields`。

这种职责划分参考 Pi 的模型调用链；endpoint 的协议与认证分离参考 Grow，来源见附录。

## 7.2 Provider、协议和模型

配置使用 provider 承接接入职责：指定服务地址、协议类型、BYOK 凭证引用及模型目录。provider ID 由部署命名，不使用厂商品牌作为协议分类。模型通过精确 `providerId/modelId` 选择；wireModelId 可单独配置，缺省为目录 modelId。不同时保留 endpoint/provider 两份注册表或选择入口。下文 endpoint 表示实际接入地址及协议边界，不是另一个配置身份。

目标设计按以下三种 wire 协议区分；当前三语言内置实现为 chat-completions，另外两种尚未交付：

| 协议类型 | 请求路径（相对 API 根地址） |
|---|---|
| `responses` | `responses` |
| `chat-completions` | `chat/completions` |
| `messages` | `messages` |

`baseUrl` 为该服务的 API 根地址，是否包含 `/v1` 由服务实际路径决定；不能统一硬编码拼接 `/v1`。类型决定请求和流协议，不能从域名猜测。模型的 wire ID 按服务实际要求填写，不按品牌枚举。

以下是共同配置职责，具体字段及支持能力以各语言公开 API 为准。`credentialRef` 指向受服务管理的 BYOK secret，不是 key 本身。

| 配置内容 | 作用 |
|---|---|
| provider 标识、协议类型、API 根地址 | 固定请求发往哪个服务及如何编码 |
| 认证方式、凭证引用 | 调用时解析 BYOK；快照只保存非敏感引用 |
| 模型目录、上下文与输出上限、工具能力 | 发送前确定能力与预算 |
| 模型引用 | 以完整 key 选择该 provider 中一个已登记模型，不复制凭证 |

具体装配代码与已支持协议见各语言文档。

模型能力数字仅为示例，部署必须按实际服务填写；不支持的推理选项在装配时拒绝。provider 内容标识覆盖 type、baseUrl、非敏感认证方式与 credentialRef、模型能力、兼容选项及协议实现版本，不覆盖 key 本身。

认证与协议分开：内置接入支持 API key 的 Bearer 或 XApiKey 发送方式，配置值分别为 `bearer` 和 `x-api-key`，构造 `Authorization: Bearer <key>` 或 `x-api-key: <key>`。凭证解析函数按 `(principal, credentialRef)` 返回本次 key 或明确错误；不得从请求正文取任意 secret 引用。自定义签名使用自定义类型的配置和同一凭证解析入口，签名字段由该模块校验。协议所需的其他非敏感头属于该实现，例如版本头。Solaris 全部使用 BYOK，不注册 OAuth endpoint、不提供订阅登录，也不自动切换到环境中的其他认证方式。缺少配置的 key 就报告凭证不可用。

启动时校验 provider 配置，从类型映射表取得协议实现，并登记模型目录和凭证解析函数。请求时按完整 provider/model key 精确查找配置，验证访问范围后调用 stream。品牌名称不参与协议选择，也不隐式添加默认地址或认证回退。具体 HTTP 与流处理可以使用适合该协议的官方 SDK，不要求自行重写网络栈。

### 自定义协议的目标边界

协议类型不是不可扩展的枚举上限。当前可注入协议处理器；未来增加新 wire 类型时，由可信部署代码在同一装配位置提供协议实现及明确类型。类型名必须唯一，未知类型在启动时拒绝；不根据未知类型降级到某个内置协议。无需修改 channel、session 或 对话与任务调度。

只换地址、模型目录或 Bearer/XApiKey 配置仍使用已有类型。只有 wire 请求、流解析或认证签名方式不能由已有实现表达时才新增类型。自定义实现使用相同的上下文、事件和最终结果类型，支持取消与有界请求，保持既有错误及工具调用语义；需要特殊签名时由同一接入模块解析 BYOK secret，不在 session 内保存签名材料。它不引入 OAuth 登录路径。

启动代码用一个普通的类型名到实现的映射完成选择；不增加基类、自动发现、动态安装或独立扩展注册服务。自定义类型随部署产物固定，遵守相同的认证隔离、恢复检查和第 7.7 节验收。注册位置是扩展点，不是允许运行时上传任意代码的业务 API。

兼容性最容易在工具 schema、推理字段、system/developer 消息、usage 和流结束标记上出现差异。协议兼容选项随 endpoint 配置保存；自定义地址使用明确配置并验证，不另做能力探测平台。额外采样参数只由明确支持它们的协议实现处理，不是跨协议通用扩展。lazy 加载减少启动代码载入，不代表删掉安装的 SDK 依赖，依赖取舍沿用第 6.5 节。

## 7.3 部署配置与 Channel 拼装

provider 配置和 BYOK 凭证由服务管理，使用前按调用者身份授权。channel 的 `ConversationConfig` 选择已注册的完整 `providerId/modelId`、推理设置和工具；子对话可以选择另一已批准模型，但不能由模型输出任意 base URL、API key 或 endpoint 配置。

创建 session 前检查生成及所有已选 conversation 配置的模型引用；workflow 的直接请求同样校验实际 configuration。引用必须存在，所用输入模态和输出预算必须满足业务需求；需要工具的 channel 必须对该 endpoint 完成工具调用验收。模型目录不是实际服务能力的证明。部署可以只配置当前启用 channel 所需模型，不要求三个示例共用一个模型。

- 告警研判：workflow 的规划与报告角色无工具；阶段调查角色使用支持工具调用的模型，在授权范围内取证及委派。各角色模型与协议引用在初始化时固定。
- NL2SQL：选择文本模型，设置有限输出预算和适合该模型的低推理配置，保留业务格式校验。不支持的推理值不强行透传。
- 威胁狩猎：主模型和专用子模型分别配置。各自的模型请求申请并发额度；父级等待 child 时不占模型调用额度。

endpoint 原生结构化输出列为待定，首版不提供配置或统一业务 JSON Schema 输出合同；工具参数的 strict schema 也不能等同于最终回答的 schema。首版仍由 channel 的 `readOutput` 校验报告或 SQL，截断、缺字段及不符合约束的输出不得返回业务成功。不为格式修正增加默认的多轮自检流程。

## 7.4 认证和 Session 恢复

认证在每次请求时解析。Solaris 只接入明确配置的 BYOK secret，由部署环境或受控凭证存储提供；session 保存 endpoint、凭证引用及其归属，不保存 secret。BYOK 可以由部署方或使用方提供，不要求每次业务请求携带明文 key，也不因此增加密钥管理产品。不得把 API key、Authorization header 或已解析的 secret 放进任何对话或 sideband 的采样选项、请求快照或 JSONL。

凭证轮换不要求重写历史。新的请求使用当前有效凭证，但该凭证必须仍属于原服务账户与授权范围；换成另一账户不能伪装成单纯换 key。不同凭证归属使用各自的模型配置视图与认证解析上下文，不通过共享可变配置临时替换 key。相同授权范围内可以复用；子对话只能使用所属 session 已授权的 endpoint 和凭证范围。恢复时若凭证引用失效或归属权限被撤销，保持 blocked，不回退到服务默认 key。

**模型引用不能代替配置版本。** 请求恢复会按完整 key 定位 provider 配置；同名配置若改了地址、协议或模型，可能把原上下文发往另一服务。session 因而保存非敏感 provider/model 配置的内容标识，恢复前必须比较。启动完成后在用目录保持不可变，不提供运行中修改注册项或自动刷新模型目录的接口。变更通过排空活动工作后重新部署完成，不自动跨 endpoint 故障转移。凭证轮换按前述规则独立处理。

第 9 章的内容发布只涉及允许修改的提示词与经验，不修改本节的 provider/model 注册项。内部反馈分析 channel 选择独立授权的 BYOK 模型配置，其用量归属分析 session，不并入被评价的业务输入。

这只能固定本地配置。供应商若让同一模型别名指向新版本，本地无法恢复旧服务行为；业务需要时选择服务提供的版本化模型标识，并保留实际响应中的模型信息。恢复后再次发送模型请求可能产生第二次生成和费用，远端会话 ID、缓存键及 Solaris requestId 都不是远端恰好一次执行的保证。

## 7.5 流式结果和工具调用

当前内部消息保留文本、reasoning blocks、工具调用、用量和结束原因。Chat Completions 的 `reasoning_content` 被读取为 `reasoning` block，并在后续请求中以 `reasoning_content` 发回；没有额外 signature 或协议 metadata 的公开字段。SSE 面向调用方暴露 SDK 定义的 delta/activity，不直接转发供应商原始事件。

流消费按 delta 顺序更新内存预览。core 收到 `result` 后仍等待迭代器正常结束才保存完整结果；迭代异常按失败收尾，不会把异常伪装成 `ModelEvent`。持久 attempt 及业务结果由 core 管理，协议不提交业务状态。

部分文本和工具参数 delta 只能表示进度。工具执行必须等待完整的模型结果完整提交并建立工具调用记录；业务成功还须等待结果持久化和 channel 输出校验。stop 为 length 时即使文本可以解析也判为截断失败，不执行其中的工具调用。因此“模型已回答”不足以证明 SQL 或报告完整。流中断留下的 partial 不能拼到下一次尝试后当作一个完整回答。

## 7.6 模型请求重试、超时和并发

本节关于 retryable、指数退避、retryAfterMs 和权限分类重试是目标设计，不是已交付的统一 API。当前类型提供有限 `maxAttempts`，协议每个 attempt 只发送一次；没有权限分类请求，也没有 retryAfter 字段或 HTTP 层重试。

目标设计保留 requestRef、attempt、有限次数、原期限和压缩替代请求的额度关系，避免重新进入处理函数时重置预算。更细的网络错误重试分类及退避策略仍须由公开类型和三语言实现明确后才可视为交付。

当前恢复沿原请求检查点、已保存终态、次数和期限继续；已保存的完整结果不会重新请求。错误重试细分类与各用途恢复矩阵仍属待实现设计，不能用于推断当前有 permission-purpose 调用。

| 情况 | 处理 |
|---|---|
| 短暂网络或服务错误 | 是否重试按当前 core 实际错误映射及有限 attempt 规则处理 |
| 认证错误、模型不存在、协议参数不被接受 | 报告接入错误，不通过反复生成修复 |
| 上下文溢出 | 采用已有压缩路径；压缩无法解决则失败 |
| 用户取消 | 按原用途收尾，不作为网络错误重试 |

interrupt 后将新输入并入原 turn 是目标设计；当前 SDK 未提供该模式。
| 进程中断 | 业务、压缩及 ask 按检查点恢复。恢复后再次发送模型请求可能重复计费 |

`timeoutMs` 是支持它的 SDK/协议请求选项，不等于整个输入或 workflow 的期限。接入必须有有限请求超时，并按第 6.4.5 节传递取消和限制本地收尾；不能通过每次重试重置计时，把业务明确设置的总期限变成无限等待。submission 保存输入期限；对话调用服从 turn 纳入输入后收紧的期限，单次生成和 workflow 服从原处理期限，child 与辅助调用只能进一步收紧。恢复使用原期限的剩余时间，不为所有 session 增加长期计时服务。

模型并发额度包围一次 endpoint 流调用及其本地收尾，不覆盖请求的退避、工具执行和等待子对话。它不是 HTTP attempt 计数器；不能关闭内部重试的实现不满足首版接口合同，不按单次请求接入。远端在断连后是否继续计算无法由本地额度控制。

## 7.7 验收边界

以上是 Solaris 的设计要求，没有执行供应商请求。首次启用某个 endpoint 时，验证它实际使用的能力即可，不要求实现全供应商测试矩阵：

| 验证 | 判断依据 |
|---|---|
| 文本与流结束 | 最终回答、结束原因和 usage 正确；缺失 usage 不伪造为已知零成本 |
| 工具调用（需要时） | 分片参数和多工具关联正确；完整结果之前不执行 |
| 认证及兼容参数 | 错误可识别，secret 不落盘；不支持字段不会悄悄改变业务要求 |
| 取消、超时及 429/5xx | 请求次数有界，无 SDK/协议/宿主三层重试相乘；取消不会进入重试 |
| 流中断与重启 | partial 不成为结果；重发沿用受检查的模型配置 |
| BYOK 隔离 | 同名 endpoint 在不同凭证范围内不串用 key；撤销后恢复被阻止，无 OAuth 或默认 key 回退 |
| 自定义第四种类型 | 无需修改业务与调度代码；未知类型启动失败，事件、工具及取消语义通过同一验收 |
| 配置变化 | 相同 ModelRef 改 endpoint 或协议后阻止恢复；合规凭证轮换可继续 |
| 缓存配置与稳定转换 | 只发送已确认支持的字段；同一冻结请求重试转换一致，缓存不可用不改变内容或授权 |
| 截断输出 | 生成结束后，业务校验仍能拒绝不完整结果 |

源码、原始调用链和证据范围见[附录 A.6](../references/appendix-references.md#a6-llm-provider-接入证据)。

当前主回答、摘要和 ask 共用同一协议边界；重试由 core 控制，协议单个 attempt 不隐式重发。通用 sampler/EndpointProtocol 扩展模型仍是设计描述，详见[第 11.2 节](11-execution-boundaries.md#112-sampler)。
