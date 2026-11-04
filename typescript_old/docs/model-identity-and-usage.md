# TypeScript：模型身份与用量

已实现，首次正式发布前仍为 0.1.0。共同语义见[模型身份 change](../../openspec/changes/archive/2026-10-27-use-provider-model-identity/proposal.md)、[统计 change](../../openspec/changes/archive/2026-10-27-add-token-cache-statistics/proposal.md)与[第 17 章](../../docs/design/runtime/17-model-identity-and-usage.md)。语言增量见[模型身份](../openspec/changes/archive/2026-10-27-use-provider-model-identity/proposal.md)及[统计](../openspec/changes/archive/2026-10-27-add-token-cache-statistics/proposal.md)。

## Provider/model

公开配置为 `ServerOptions.providers: readonly Provider[]`；`ProviderProtocol` 接收 `{provider,payload,secret}`。generation/role 的 `model`、`Access.model` 与内部冻结 `Request.model` 均为精确 `providerId/modelId` 字符串。第一个 `/` 后的完整值为目录 modelId；保留大小写及额外斜线，不 trim、URI decode 或近似匹配。`Provider.models` 的目录项保留 `id`，可选 `wireModelId`，省略时使用 id。

`channel.ts` 校验唯一 provider/model，并冻结配置。`core.ts` 仅持有 providers Map；`StoredPayload.model` 只保存实际 wire 名。摘要沿用原 source 的 selected key，替代请求不改原身份。恢复比较整个 Provider 与实现摘要，历史读取不查当前目录。完整和增量 validator 均校验请求身份、wire 映射及出生后不变的 owner/purpose/summaryFor。

## 逐字段确认

`Usage` 保留 input/output/cacheRead/cacheWrite/reasoning 五个可选非负安全整数。`finalFields: UsageField[]` 替换 `usageFinal`；`util.mergeUsage` 为协议事件的唯一合并规则，记录校验复用它。省略值保留，临时值可更正，最终值相同重报幂等且不降级，不同值整次拒绝。重复 finalFields 按集合处理。最终缓存分项依赖最终 input，reasoning 依赖最终 output。

Chat Completions 只在非空 usage 且 `choices=[]` 的明确计量块中确认本帧报告字段；普通 choices 中的 usage 只作临时观测。包括 cache_write_tokens，不因 finish_reason、DONE、业务成功或字段齐全升级确认。后续流失败不会清除已提交确认。

## 只读统计

`Session.usage({requestId?,investigationRef?})` 与 `GET /channels/{channel}/sessions/{sessionId}/usage` 返回相同 scope/snapshot/totals/byModel/byPurpose。未知查询字段、缺少调查所需 requestId 为 `400 invalid-usage-scope`；范围缺失或不匹配为 `404 usage-scope-not-found`；任何求和超过安全整数上限为 `503 usage-overflow`。未知值显式为 null，分组按 UTF-8 字节序。具体 Metric、命中率和覆盖定义由根合同维护。

Journal State 用共享 RecordTree 保存从原提交写集派生的 request/attempt/input/调查关联。它只引用原不可变事实，不存总量、不另持久化；冷打开从完整 JSONL 同一路重建，候选及索引在整行写完后一起发布。rewind 保留所有物理分支的真实 attempt；每次统计遍历事实集合一次，不扫描各 head 的历史前缀。loop 通过原记录前缀绑定每轮 submission；摘要按 summaryFor 归属。委派请求保留原外部 submission；ask 的模型身份来自目标配置，计量归发送方。调查范围从出生时保存的 conversationId 与祖先 CID 纳入整棵监督子树，不查当前父 turn 或重扫各历史 head。公开 investigationRef 只接纳程序创建的根调查；内部 child key 或 conversationId 不成为用量查询别名。interactive 按原 submission 或 included 主 turn 绑定，queued/discarded 未纳入输入为空，仍不接受 investigationRef。

读取在 await 授权前同时捕获索引和 commitSeq，交付前复核当前 session 所有权、基础 read（sources 为空且不携 model）和关闭/存储状态。不会遍历证据读取权、加载正文附件、解析凭证、恢复业务或修复尾部；原 JSONL 完整性校验保留。

旧数据卷保留原格式；本次不补造身份或从 usageFinal 推断逐字段确认。包含旧 endpoint/ModelRef 快照或旧 attempt 格式的日志按原完整性边界拒绝，不提供双格式互读。

受控验证与源码外 tarball 消费证据见[development](development.md)。真实 provider/MCP 连接不由本次受控 fixture 声称完成。
