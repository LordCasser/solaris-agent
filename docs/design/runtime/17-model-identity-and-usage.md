# 17. 模型身份、token usage 与缓存统计

状态：三语言按两个独立 change 先完成[模型身份](../../../openspec/changes/archive/2026-10-27-use-provider-model-identity/proposal.md)，再完成[用量统计](../../../openspec/changes/archive/2026-10-27-add-token-cache-statistics/proposal.md)。共同要求见 [M-01 至 U-05](../../prd/model-usage.md)，语言实现见 [TypeScript](../../../typescript/docs/model-identity-and-usage.md)、[Python](../../../python/docs/model-identity-and-usage.md)、[Rust](../../../rust/docs/model-identity-and-usage.md)。验收证据见[实现矩阵](../../implementation-matrix.md)。

## 17.1 当前已有的事实

三语言按 requestRef/attempt 保存五个可选计量字段和逐字段 finalFields；累计快照更新原 attempt，重发建立新 attempt。Chat Completions 映射 input、output、cacheRead、cacheWrite、reasoning。session 统计接口投影这些持久事实，[第 13 章](../service/13-reports.md)的跨 session report 仍是后续目标。

模型引用统一为 providerId/modelId。请求在顶层 model 固定所选目录身份，在 payload.model 固定实际 wire 名，执行配置来自 session 锁定的 generation/role。不能从 wire model 反推调用时选择的目录身份。

这次仍由原 JSONL 事实负责恢复与统计。不会因为 Grow 使用 UsageLedger，就在 Solaris 再维护一份需要与 attempt 对账的持久累计账本。

## 17.2 唯一模型身份

```text
providerId/modelId  →  唯一目录项  →  锁定的协议、地址、认证引用、能力与 wireModelId
        │
        └── 授权、请求归属、usage 分组使用同一 key
```

provider 是部署注册的一组接入配置，可表示直连服务或代理实例，名称不是协议枚举。现有 endpoint 的职责迁到 provider：协议类型、baseUrl、BYOK 凭证引用、模型目录仍只有一份配置。协议处理器继续负责一次 wire 请求，不根据 provider 品牌猜协议，也不增加 OAuth 或多层路由。

模型引用采用精确字符串 `providerId/modelId`。providerId 不包含 `/`，第一个 `/` 后的完整内容是 modelId，允许其包含后续 `/`。两部分非空，保留大小写，不 trim、大小写折叠或 URI decode 后匹配。目录装配拒绝重复完整 key；裸模型名、友好显示名和响应中的 model 都不是可用别名。

目录项可显式配置 wireModelId，省略时采用该项 modelId。发送给服务的是锁定 wireModelId，记录与权限使用选中的完整 key。例如 `gateway-a/analysis` 和 `gateway-b/analysis` 均可发送 `same-wire-model`，但必须留下两组统计；同一 provider 中两个不同目录项映射同一 wire model 也不合并。

每个冻结请求保存 selected model key，并引用原 session 中锁定的接入配置。requestRef 与 attempt 仍是调用实例身份；完整 model key 唯一标识的是目录项，不代表“同模型的请求只执行一次”。重试、摘要、直接生成及调查都在各自请求出生时确定 key。响应别名只可作为协议诊断，不能覆盖选中身份。

恢复核对原配置与实现身份，不能只比较 key 字符串。相同 key 的 baseUrl、协议、wireModelId、能力或凭证引用改变，仍须按原合同阻塞不匹配执行；当前 secret 值在调用时解析，轮换密钥不改统计身份。历史统计使用锁定 key，不依赖当前目录还能解析它。

## 17.3 五个计数与最终确认

| 字段 | 归一后的含义 |
|---|---|
| input | 本次完整输入 token，包含缓存读取/写入涉及的输入 |
| output | 本次完整输出 token，包含协议计入输出的 reasoning 等部分 |
| cacheRead | 从缓存读取的输入 token，不再加到 input |
| cacheWrite | 写入缓存的输入 token，不再加到 input |
| reasoning | output 内的推理分项，不再加到 output |

`total=input+output`，只在需要展示时计算，不保存另一份 total。完整 input 是本次上下文消耗的依据，缓存命中不减少上下文；历史累计 input 也不等于下一次请求长度。只统计这些字段不提供费用估算或真实 KV 显存占用。

协议适配负责把供应商口径转成上述含义。Chat Completions 的 prompt_tokens 已是完整输入，cached_tokens 与 cache_write_tokens 是细分；Messages 的 input_tokens 是未命中且未写缓存部分，需要与明确报告的缓存读写相加才能得到完整输入。后者只是归一规则的例子，本 change 不实现 Messages 或 Responses。不能因为一个字段没出现，就凭模型名猜它为零。字段映射依据见 17.8。

五个可选数值及 finalFields 随原 attempt 保存，不增加独立记录源。finalFields 按集合处理，重复名称不重复计数；协议事件只为本事件实际携带并已确认的值标记最终，缺省表示本次没有新增最终确认。JSON 的 1、1.0 与 1e0 是同一整数；布尔值、非整数及超出安全整数上限的值拒绝。

Chat Completions 中，带有效 usage 且 choices 为空的块确认该块实际携带的字段，不要求此前先收到 finish_reason。finish_reason、DONE 或业务结果本身不确认计量；最终块没带的旧临时字段仍保持临时。流中断可能没有最终用量块，已保存的确认不会因此撤销。

例如先收到 `{input:100,cacheRead:60}` 的临时快照，最终只报告 `{input:100,output:20}`。input/output 可以最终确认，cacheRead 仍是临时值；不能因总量完成就把 60 当成最终命中数。相反，供应商若已在响应开始确认最终 input/cacheRead，输出中途断流也不使它们重新变成未知。

处理规则：

1. 更新同一 attempt 已报告字段，省略字段保留此前观测；不逐事件相加，也不用 max 隐藏最终修正。
2. finalFields 只能包含本事件有值的字段。cacheRead/cacheWrite 最终确认时，input 必须已最终确认或在同批确认；reasoning 同理依赖最终 output。
3. 尚未最终确认的值可以被后续累计快照修正；已经最终确认的值只接受相同值重报，不降级、不接受不同值覆盖。
4. 非负安全整数、分项不得超过其最终所属总量等事实约束在候选提交前检查。非法计量事件按 invalid-usage 处理，保持此前已提交事实；不能裁剪成合法值或填零。不全局假设 cacheRead 与 cacheWrite 必定互斥，是否可相加由具体协议定义。
5. 最终数值、相应确认元数据一起提交；持久确认后才用于公开统计。结果失败、截断或后续业务校验失败都不抹掉已确认计量。

完全未知、临时观测和最终已知是三种状态。对外不复用一个“完整”布尔值同时表达总 token 和可选缓存/reasoning；某字段缺失不影响另一个字段的完整性。协议 result/stop、HTTP 成功以及业务 completed 均不自动把字段升级为最终值。

## 17.4 汇总与命中率

一个统计范围有 N 个已登记 attempt。每个字段统一返回：

```text
{ observed, reportedAttempts, finalAttempts }
```

observed 是该字段所有已报告值之和，可能包含临时观测，并非账单或保证下界。reportedAttempts 统计有值的 attempt，finalAttempts 统计该值已最终确认的 attempt。未知数为 `N-reportedAttempts`，临时数为 `reportedAttempts-finalAttempts`。N>0 而没有观测时 observed=null；N=0 时 observed=0。input/output 均对全部 N 最终已知时才返回 total，否则 total=null。

缓存命中率采用一组明确样本 E：input 与 cacheRead 都已最终确认的 attempt。定义：

```text
eligibleAttempts   = |E|
eligibleInputTokens = Σ input(E)
hitTokens           = Σ cacheRead(E)
hitRate             = hitTokens / eligibleInputTokens
attemptCoverage     = eligibleAttempts / N
inputCoverage       = eligibleInputTokens / Σ input(所有 attempt)
```

分母为零时比率为 null。inputCoverage 只在全部 attempt 的 input 最终已知且总输入大于零时返回，否则 null；attemptCoverage 不依赖未知 token。比率统一为 0–1，显示层才格式化百分比。分组汇总先累加分子、分母和计数，再计算比率，不能平均每次请求或每个模型的百分比。

| 两次调用 | 最终 input | 最终 cacheRead |
|---|---:|---:|
| A | 100 | 90 |
| B | 900 | 未报告 |

这里 hitRate=90%，attemptCoverage=50%，inputCoverage=10%。把 B 的缺失当作 0 会得到误导性的 9%。如果 B 明确报告 0，则 hitRate 才是 9%，两个覆盖率都是 100%。cacheWrite 未知不影响这组 read 统计；write 的观测与最终确认单独展示。

`nonReadInputTokens` 只在全部 attempt 的 input/cacheRead 最终已知时返回 `Σ(input-cacheRead)`；它包含缓存写入，不表示“从未进入缓存的输入”。不提供需要猜测读写重叠关系的全局 fresh-input 指标。所有求和按共同安全整数上限检查，溢出明确失败，不饱和或四舍五入成伪精确值。

## 17.5 归属决定统计集合

最小计量单位始终是 `(session, requestRef, attempt number)`，先折叠该身份的最新提交，再聚合。模型身份、purpose 和执行归属在原请求准备时固定；摘要有自己的请求，复用原来源归属，但 purpose=summary。

| 结构 | 如何归属 |
|---|---|
| generation / workflow 直接请求 | 原外部 submission |
| workflow 调查 | 调查所属外部 submission，同时可按该调查引用缩小范围 |
| interactive 主对话 | 原 turn；requestId 通过已纳入关系定位 turn，不按当前活动输入猜测 |
| 阻塞摘要 | 被服务的原请求的业务输入/turn/调查范围，保留独立 requestRef 和 summary 用途 |
| loop | 原轮次 submission，读取全 session 时包含所有轮，不能只扫描当前轮投影 |

父流程总量直接从所属 attempt 集合计算。已经扫描子调查的 attempt，就不能再加一次 child 小计。调查范围同时给出外部 requestId 和实际返回的 investigationRef；不同 loop 轮次可复用同一局部名，但公开引用带原轮次命名空间，不接受局部名回退。同一 turn 将来若纳入多个输入，各输入视图都能引用该 turn 的统计，但这些重叠视图不能相加为 session 总量。queued/discarded 且未纳入的输入没有执行用量。公开根调查 ref 统计其监督子树；内部 child key 或生命周期 ID 不能作为查询别名，interactive 继续使用 session/input 范围。

分组提供 byModel 和 byPurpose，各自是同一范围的完整划分；二者是两个观察角度，不能把两组再相加。当前真实用途包含 answer、summary 和委派 ask；ask 使用目标角色的模型，但归发送方的原输入与调查树。observe/send 不创建模型 attempt，未实现的 permission 或后台能力不产生占位计量。

重试另计 attempt；重新查询、从日志恢复、原 requestId 去重、读既有工具事实都不新增用量。进程在 provider 实际消耗后、计量提交前退出，会留下未知/临时数据；不为了填满统计重发模型或请求账单。

已有 rewind 分叉复用祖先消息，不产生新消耗。session 总量包含所有物理分支的真实 attempt，不能随 current 变更而减少。分支成本归因另立合同，本次不增加 branch 查询参数。

## 17.6 一个 session 统计入口

共同 HTTP：`GET /channels/{channel}/sessions/{sessionId}/usage`，可选 requestId；调查范围同时提供 requestId 和 investigationRef。SDK 的方法拼写由语言决定，复用相同只读投影。返回 scope、snapshot.commitSeq、totals、byModel、byPurpose；精确字段见[统计 spec](../../../openspec/changes/archive/2026-10-27-add-token-cache-statistics/specs/usage-statistics/spec.md)。

SDK usage 入口固定已提交快照，在该快照中解析输入、调查、请求与 attempt，再检查读取及交付授权。HTTP 先复用公开 open 进行基础预检查，再调用 usage；open 不投影统计，其预检查不是快照边界。固定后即使授权等待期间有新 usage 提交，也不能把新 seq 标在旧统计上。下一次查询可以看到更新；没有查询引发的写入、尾部修复、业务恢复或外部模型请求。

统计只投影配置身份、归属、计数和确认信息，不展开对话、解引用证据或额外读取正文附件，不依赖旧业务实现和 BYOK 凭证。打开 JSONL 仍沿原完整性校验，不承诺跳过包含正文的原始日志行或绕过结构损坏。open 的基础 read 和统计 read 使用空 sources、不附带 model，检查当前 session 读取权及所有权；正文 view/messages/facts 仍执行各自交付授权。调查范围另校验它属于指定外部输入。

原 session 不存在返回 404；requestId/调查不存在或不属于指定范围返回 404；缺少调查所需 requestId 返回 400。读取权拒绝为 403，暂不可确认或存储损坏为既有 503。响应前再次检查读取资格；失权不返回旧聚合。计量缺失按未知展示，归属或请求引用损坏则不能静默跳过后声称总量完整。

先实现 session 内接口，跨 session `/report`、时间窗、业务耗时、费用及任意 groupBy 均不纳入这两个 change。未来 report 可复用同一统计值类型，不能另定 cacheRead 的分母。

## 17.7 三语言的落点

共同层只规定身份和统计结果。TypeScript 复用不可变 JSON 与 Journal Promise 提交，Python 复用 asyncio 状态所有权与线程文件读取，Rust 复用 Records/Arc 快照与类型化 Attempt；均在原持久事实之上做只读计算，不要求相同模块树或字节编码。

两个 change 已分别验收归档：先完成 provider/model 身份贯通，再完成字段确认与统计；与委派的组合行为随后在独立集成 change 中核对。首次发布前保持 0.1.0，不建 endpoint/provider 双入口兼容层，不默认迁移已有日志。旧数据卷离线保留为原格式历史，新服务使用新目录；新旧格式不可静默互读。升级与恢复证据逐语言记录，共同 schema 已按验收结果登记，历史卷不默认迁移。

## 17.8 参考依据与采用范围

Grow 固定于本地干净的相关源码提交 `87e71b4dbef78ffceeabce807c15b02882806e2c`：

- [provider_catalog.rs](https://github.com/LordCasser/grow/blob/87e71b4dbef78ffceeabce807c15b02882806e2c/crates/codegen/shell/src/agent/provider_catalog.rs#L72-L86) 把 provider/model 构成目录 key，[config.rs](https://github.com/LordCasser/grow/blob/87e71b4dbef78ffceeabce807c15b02882806e2c/crates/codegen/shell/src/agent/config.rs#L1836-L1842) 精确查找；[同 wire 名测试](https://github.com/LordCasser/grow/blob/87e71b4dbef78ffceeabce807c15b02882806e2c/crates/codegen/shell/src/session/actor/tests/record_response_token_usage_tests.rs#L185-L230) 验证按捕获的 provider/model 分组。
- [TokenUsage](https://github.com/LordCasser/grow/blob/87e71b4dbef78ffceeabce807c15b02882806e2c/crates/codegen/sampling-types/src/conversation.rs#L2395-L2433) 区分完整输入与缓存读写的已知状态；[UsageTotals](https://github.com/LordCasser/grow/blob/87e71b4dbef78ffceeabce807c15b02882806e2c/crates/codegen/chat-state/src/usage.rs#L33-L49) 记录缓存读已知样本的输入量和缺失次数，[覆盖测试](https://github.com/LordCasser/grow/blob/87e71b4dbef78ffceeabce807c15b02882806e2c/crates/codegen/chat-state/src/usage.rs#L395-L418) 防止未知样本稀释命中率。
- [attempt settlement](https://github.com/LordCasser/grow/blob/87e71b4dbef78ffceeabce807c15b02882806e2c/crates/codegen/chat-state/src/actor/mutations.rs#L673-L751) 以稳定 attempt key 去重并在持久确认后更新用量。Solaris 保留原 attempt 更新机制，不复制 Grow 的 actor segment、子账单或费用账本。

2026-10-27 核对的协议依据：[OpenAI Chat 流事件与 usage 字段](https://developers.openai.com/api/reference/resources/chat/subresources/completions/streaming-events)明确 prompt/completion 总量及缓存读写细分；[include_usage 行为](https://developers.openai.com/api/reference/resources/chat/subresources/completions/methods/create)说明最终空 choices 用量块，以及流中断可能缺失该块；[输出 token 说明](https://developers.openai.com/api/docs/guides/token-counting)区分完整输出和可见正文；[Claude 缓存计数](https://platform.claude.com/docs/en/build-with-claude/prompt-caching)说明总输入须相加未缓存、缓存读、缓存写三部分。只采用这些计量口径，不引入价格、额外协议或缓存开关。

逐字段 finalFields、session 内读取接口和本章的最小分组是 Solaris 的设计选择，不宣称 Grow 使用完全相同的公开 schema。Grow 的 transcript display cache 校验也不是供应商 KV cache 指标，不能因文件名含 cache 就混为一谈。
