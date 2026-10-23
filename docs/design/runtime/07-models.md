# 7. 模型接入

## 7.1 接入入口

模型调用来自 generation、workflow 的直接请求、conversation 的 turn，或压缩、ask/权限分类，共用 sampler。channel 为这些调用选择已注册的 endpoint 与模型配置；协议实现只负责一次模型请求，不管理 session 或业务流程。

一次调用分三步：

1. 调用方准备模型引用、上下文和采样设置，完成第 8 章的输入预算检查，保存请求检查点后才发起调用。
2. sampler 检查当前授权、申请全局许可，按 endpoint 类型选择协议并解析当前 BYOK，执行一次请求。
3. 调用方在 sampler 验证流完整结束后保存结果或有限重试；只有业务生成决定回答或创建工具，摘要、ask 及权限分类按各自合同处理。

以下为 Solaris 内部接口草案；具体事件字段在实现时按文本、推理、工具参数、用量及结束原因定义，不透传供应商原始事件：

```ts
type ModelRef = { endpoint: string; modelId: string };

type EndpointProtocol = {
  stream(request: ModelRequest, signal: AbortSignal): AsyncIterable<ModelEvent>;
};
```

`ModelRequest` 包含模型配置、消息、工具定义、采样选项和本次解析的认证数据，仅存在于请求内存中。`ModelEvent` 区分进度、完整结果和错误；每次调用必须以一个完整结果或错误结束，异常及无终态的断流都按失败处理。最终结果包含结构化内容、工具调用、用量和结束原因。协议本身不提交业务结果，由原 turn 或单次处理路径校验保存。

协议实现使用以下最小事件合同；所有 JSON 数据必须可序列化，错误对象不保存 SDK exception 实例：

```ts
type ModelEvent =
  | { type: "usage"; usage: Usage; usageFinal?: boolean }
  | { type: "delta"; index: number; kind: "text" | "reasoning" | "tool-arguments"; text: string }
  | { type: "result"; message: ModelMessage; stop: "stop" | "tools" | "length"; usage?: Usage; usageFinal?: boolean }
  | { type: "error"; code: "auth" | "context-overflow" | "rate-limit" | "transport" | "invalid-request" | "cancelled" | "other"; retryable: boolean; retryAfterMs?: number; usage?: Usage; usageFinal?: boolean };
```

`ModelMessage` 保存 role 与有序内容块：文本块含 text；推理块含 text 及可选签名；工具调用块含 callId、name 和已解析 JSON 参数；工具结果块含 callId、内容与 isError。协议额外需要的消息 ID、加密推理内容等保存在该消息的协议专用 metadata 内，只允许实现显式声明的可持久字段，不保存 HTTP 头、密钥、完整 SDK 响应或任意调试对象。内部元数据不直接发给 SSE 客户端。

`ModelRequest` 的持久部分是 endpoint/model 配置标识、消息数组、固定工具定义、输出 token 上限、推理选项及第 8.2 节适用的缓存字段和非敏感派生依据；认证数据在发送前单独合入内存。协议实现保持内容块、历史消息及工具定义的稳定转换，不插入每次变化的上下文前缀。delta 不表示工具参数合法，最终 result 才提供完整消息；终态后的事件按协议错误处理。Usage 口径见[第 8.3 节](08-context-budget.md#83-usage-口径)。无 usage 表示未知，错误和截断也保存已取得用量；usageFinal 缺省 false，只有 input/output 均为协议确认的最终用量时才给 true，不按 result/stop 自动推断。可选缓存/reasoning 字段可以缺失；后续本地或业务校验失败不抹掉已确认的用量，也不把局部快照升级为最终值。

这种职责划分参考 Pi 的模型调用链；endpoint 的协议与认证分离参考 Grow，来源见附录。

## 7.2 Endpoint、协议和模型

Solaris 面向配置使用 endpoint：一个 endpoint 指定服务地址、协议类型、BYOK 凭证引用及模型目录。endpoint ID 由部署自行命名，例如 `primary`、`analysis`，不使用厂商品牌作为内置分类。模型通过 `{ endpoint, modelId }` 引用它，不增加另一套 provider 注册表。

三种内置类型按 wire 协议区分：

| Endpoint 类型 | 请求路径（相对 API 根地址） |
|---|---|
| `responses` | `responses` |
| `chat-completions` | `chat/completions` |
| `messages` | `messages` |

`baseUrl` 为该服务的 API 根地址，是否包含 `/v1` 由服务实际路径决定；不能统一硬编码拼接 `/v1`。类型决定请求和流协议，不能从域名猜测。模型的 wire ID 按服务实际要求填写，不按品牌枚举。

以下是 **Solaris 配置示意**，不是已经实现的 API。`credentialRef` 指向受服务管理的 BYOK secret，不是 key 本身。

```ts
// 这里的 token 数值仅用于说明字段。
const endpoint = {
  id: "primary",
  type: "responses",
  baseUrl: "https://llm.example.net/v1",
  auth: { scheme: "bearer", credentialRef: "team-a/llm-key" },
  models: [{ id: "analysis-model", contextTokens: 64000, maxOutputTokens: 4096, tools: true, reasoningValues: ["low", "medium"] }],
};

// Solaris ModelRef。
const model = { endpoint: "primary", modelId: "analysis-model" };
```

模型能力数字仅为示例，部署必须按实际服务填写；不支持的推理选项在装配时拒绝。endpoint 内容标识覆盖 type、baseUrl、非敏感认证方式与 credentialRef、模型能力、兼容选项及协议实现版本，不覆盖 key 本身。

认证与协议分开：内置接入支持 API key 的 Bearer 或 XApiKey 发送方式，配置值分别为 `bearer` 和 `x-api-key`，构造 `Authorization: Bearer <key>` 或 `x-api-key: <key>`。凭证解析函数按 `(principal, credentialRef)` 返回本次 key 或明确错误；不得从请求正文取任意 secret 引用。自定义签名使用自定义类型的配置和同一凭证解析入口，签名字段由该模块校验。协议所需的其他非敏感头属于该实现，例如版本头。Solaris 全部使用 BYOK，不注册 OAuth endpoint、不提供订阅登录，也不自动切换到环境中的其他认证方式。缺少配置的 key 就报告凭证不可用。

启动时校验 endpoint 配置，从类型映射表取得协议实现，并登记模型目录和凭证解析函数。请求时按 ModelRef 查找配置，验证访问范围后调用 stream。品牌名称不参与协议选择，也不隐式添加默认地址或认证回退。具体 HTTP 与流处理可以使用适合该协议的官方 SDK，不要求自行重写网络栈。

### 自定义第四种类型

三种类型是内置支持范围，不是不可扩展的枚举上限。新增协议由可信部署代码提供一个类型名和 `EndpointProtocol` 实现，在同一个启动注册位置加入。类型名必须唯一，未知类型在启动时拒绝；不根据未知类型降级到某个内置协议。无需修改 channel、session 或 对话与任务调度。

只换地址、模型目录或 Bearer/XApiKey 配置仍使用已有类型。只有 wire 请求、流解析或认证签名方式不能由已有实现表达时才新增类型。自定义实现使用相同的上下文、事件和最终结果类型，支持取消与有界请求，保持既有错误及工具调用语义；需要特殊签名时由同一接入模块解析 BYOK secret，不在 session 内保存签名材料。它不引入 OAuth 登录路径。

启动代码用一个普通的类型名到实现的映射完成选择；不增加基类、自动发现、动态安装或独立扩展注册服务。自定义类型随部署产物固定，遵守相同的认证隔离、恢复检查和第 7.7 节验收。注册位置是扩展点，不是允许运行时上传任意代码的业务 API。

兼容性最容易在工具 schema、推理字段、system/developer 消息、usage 和流结束标记上出现差异。协议兼容选项随 endpoint 配置保存；自定义地址使用明确配置并验证，不另做能力探测平台。额外采样参数只由明确支持它们的协议实现处理，不是跨协议通用扩展。lazy 加载减少启动代码载入，不代表删掉安装的 SDK 依赖，依赖取舍沿用第 6.5 节。

## 7.3 部署配置与 Channel 拼装

endpoint 配置和 BYOK 凭证由服务管理，使用前按调用者身份授权。channel 的 `ConversationConfig` 选择已注册的 `ModelRef`、推理设置和工具；子对话可以选择另一已批准模型，但不能由模型输出任意 base URL、API key 或 endpoint 配置。

创建 session 前检查生成及所有已选角色配置和已启用权限分类的模型引用；workflow 的直接请求同样校验实际角色配置。引用必须存在，所用输入模态和输出预算必须满足业务需求；需要工具的 channel 必须对该 endpoint 完成工具调用验收。模型目录不是实际服务能力的证明。部署可以只配置当前启用 channel 所需模型，不要求三个示例共用一个模型。

- 告警研判：workflow 的规划与报告角色无工具；阶段调查角色使用支持工具调用的模型，在授权范围内取证及委派。各角色模型与协议引用在初始化时固定。
- NL2SQL：选择文本模型，设置有限输出预算和适合该模型的低推理配置，保留业务格式校验。不支持的推理值不强行透传。
- 威胁狩猎：主模型和专用子模型分别配置。各自的模型请求申请并发额度；父级等待 child 时不占模型调用额度。

endpoint 原生结构化输出列为待定，首版不提供配置或统一业务 JSON Schema 输出合同；工具参数的 strict schema 也不能等同于最终回答的 schema。首版仍由 channel 的 `readOutput` 校验报告或 SQL，截断、缺字段及不符合约束的输出不得返回业务成功。不为格式修正增加默认的多轮自检流程。

## 7.4 认证和 Session 恢复

认证在每次请求时解析。Solaris 只接入明确配置的 BYOK secret，由部署环境或受控凭证存储提供；session 保存 endpoint、凭证引用及其归属，不保存 secret。BYOK 可以由部署方或使用方提供，不要求每次业务请求携带明文 key，也不因此增加密钥管理产品。不得把 API key、Authorization header 或已解析的 secret 放进任何对话或 sideband 的采样选项、请求快照或 JSONL。

凭证轮换不要求重写历史。新的请求使用当前有效凭证，但该凭证必须仍属于原服务账户与授权范围；换成另一账户不能伪装成单纯换 key。不同凭证归属使用各自的模型配置视图与认证解析上下文，不通过共享可变配置临时替换 key。相同授权范围内可以复用；子对话只能使用所属 session 已授权的 endpoint 和凭证范围。恢复时若凭证引用失效或归属权限被撤销，保持 blocked，不回退到服务默认 key。

**模型引用不能代替配置版本。** 请求恢复会按 ModelRef 查找 endpoint；同名配置若改了地址、协议或模型，可能把原上下文发往另一服务。session 因而保存非敏感 endpoint/model 配置的内容标识，恢复前必须比较。启动完成后在用目录保持不可变，不提供运行中修改注册项或自动刷新模型目录的接口。变更通过排空活动工作后重新部署完成，不自动跨 endpoint 故障转移。凭证轮换按前述规则独立处理。

第 9 章的内容发布只涉及允许修改的提示词与经验，不修改本节的 endpoint/model 注册项。内部反馈分析 channel 选择独立授权的 BYOK 模型配置，其用量归属分析 session，不并入被评价的业务输入。

这只能固定本地配置。供应商若让同一模型别名指向新版本，本地无法恢复旧服务行为；业务需要时选择服务提供的版本化模型标识，并保留实际响应中的模型信息。恢复后再次发送模型请求可能产生第二次生成和费用，远端会话 ID、缓存键及 Solaris requestId 都不是远端恰好一次执行的保证。

## 7.5 流式结果和工具调用

内部消息保留文本、推理、工具调用、用量和结束原因，并保存下次请求所需的协议元数据。不要先把所有历史压成 `role/content` 字符串再交给 endpoint，否则可能丢失工具关联或推理签名。SSE 面向调用方暴露业务需要的进度，不直接转发供应商原始事件；thinking 和原始请求也不默认公开。

流消费按事件顺序更新进度。sampler 暂存协议终态，确认迭代器正常结束且本地收尾后才向调用方交出唯一 result/error；迟到事件或异常使本次尝试失败，不能先提交成功。调用方收到最终结果后，先等待已发起的进度提交完成，再提交完整结果与后续状态；不能让迟到的进度覆盖最终结果。协议事件解析与业务提交在同一调用链中衔接，不再增加一套中转事件队列。

部分文本和工具参数 delta 只能表示进度。工具执行必须等待完整的模型结果完整提交并建立工具调用记录；业务成功还须等待结果持久化和 channel 输出校验。stop 为 length 时即使文本可以解析也判为截断失败，不执行其中的工具调用。因此“模型已回答”不足以证明 SQL 或报告完整。流中断留下的 partial 不能拼到下一次尝试后当作一个完整回答。

## 7.6 模型请求重试、超时和并发

每个 requestRef 保存 attempt、有限最大尝试次数和退避截止时间；压缩产生替换请求时继承原剩余额度，旧请求及 attempt 保留，不靠更换引用取得新的重试额度，purpose 标明 answer/summary/ask/permission。摘要有独立请求记录及有限额度，主回答的额度不因摘要或重新进入处理函数重置；权限分类在原 callRef 下最多两次。每次实际发起调用前提交 attempt 加一，重启不重置；次数耗尽或所属工作的有效期限到达即结束。收到明确错误后的自动重试只接受规范化错误中的 retryable，认证、参数错误和取消一律不重试；退避采用配置的指数延迟与上限，服务提供 retryAfterMs 时不得提前重试，超过剩余期限则失败。协议实现每次只发起一次请求，关闭所用 SDK 的内部自动重试；不在 HTTP 服务入口再增加重试循环。每种内置或自定义协议启用前都核对这一行为，不能仅因为 SDK 接受重试参数就认为它已生效。

进程中断或正常 close 后，未保存完整模型结果的请求可能没有可供判断的错误；这类恢复不要求凭空补出 retryable。仅原处理仍可执行、恢复及当前授权检查通过、原次数和期限尚有剩余时，才从冻结请求再次发送，并登记新 attempt。若已保存非重试错误、失败或取消决定，则继续原失败/取消路径；完整结果已保存则只处理该结果，不重新请求。前一调用的用量缺失仍保留未知，不清零或合并到新 attempt。上述规则适用于回答、摘要、ask 和权限分类各自允许恢复的调用，分类还须遵守第 1.7 节的重新判断要求。

| 情况 | 处理 |
|---|---|
| 短暂网络或服务错误 | 由调用方的有限重试策略处理；每次 endpoint 调用重新申请额度 |
| 认证错误、模型不存在、协议参数不被接受 | 报告接入错误，不通过反复生成修复 |
| 上下文溢出 | 采用已有压缩路径；压缩无法解决则失败 |
| 用户取消或明确 interrupt | 停止指定调用，不作为网络错误重试；interrupt 的 turn 按新输入继续 |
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

所有主回答、摘要、ask 与权限分类调用经过同一 sampler 函数，再进入 EndpointProtocol；职责详见[第 11.2 节](11-execution-boundaries.md#112-sampler)。重试仍由原请求记录控制，协议 SDK 禁用内部自动重试，不能额外形成不可见的 attempt。
