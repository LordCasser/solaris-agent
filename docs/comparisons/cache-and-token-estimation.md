# Prompt cache 与上下文 token 预估

本轮覆盖 Pi Durable、Pi coding-agent、Grow 和 DeepSeek Harness。Cordis 是插件与应用框架，不作为独立的模型缓存或 token 计量实现比较。Pi 固定于 `9a3ca68bda4db67efc506ec114bffe64635e8569`，Grow 固定于 `0a0dd07cd3aa35d39365ae971df8f9b316185c9d`，DeepSeek Harness 固定于 `571902028a75c64c1d767f4ae5fd099485f0ddf0`。

依据是仓库已有研究及本轮固定源码核对，没有发起真实模型请求、运行上游测试或测量缓存命中。Pi 与 DeepSeek Harness 的关键文件从固定提交读取，Grow 使用本地 `git show`。以下 Solaris 部分是分析建议，不替代现有架构决定。

## 1. 先分清缓存和计量的对象

这些客户端运行时处理的是供应商模型 API。已检查的调用路径没有在 agent 进程中维护模型 KV 张量；它们通过稳定请求前缀、缓存控制字段或路由键争取远端 prompt cache 命中。自托管模型服务如何分配显存、淘汰 KV block 或跨副本路由，属于 endpoint 服务端，不在本轮源码证据范围内。

| 对象 | 实际作用 | 不能推出的结论 |
|---|---|---|
| 远端 prompt/KV cache | 服务可能跳过共同前缀的重复计算 | 本地设置 key 不等于已经命中 |
| cache key / cache control | 请求携带的路由、缓存范围或保留偏好 | 不是请求幂等键，也不是可恢复的模型状态 |
| native continuation | 使用原生响应片段、签名或服务协议中的续接信息 | 不等同于 prompt cache，也不保证冷启动后仍有效 |
| 本地上下文投影缓存 | 减少从历史重建消息的 CPU 和遍历成本 | 不减少远端上下文占用 |
| 上下文预估 | 判断下一次请求是否可能超过窗口 | 不等于 tokenizer 的精确结果或费用账单 |
| provider usage | 服务返回本次调用的计量 | 需先统一字段口径，不能直接套用另一协议的算法 |

缓存命中的 token 仍属于输入上下文。把 cached tokens 从上下文长度扣掉，会低估窗口占用。压缩减少下次输入长度，但改写了前缀，可能降低缓存命中；缓存和压缩不能视作同一优化。

## 2. 横向结论

| 项目 | 远端缓存处理 | 上下文估算 | 历史变化后的处理 |
|---|---|---|---|
| Pi Durable | pi-ai 协议层映射 session/cache 选项；上下文保持追加；摘要请求禁用缓存选项 | 当前 head 之后有效 usage + 后续消息粗估；文本 JS length / 3.5 向上取整 | 新 head 使压缩前 usage 失去当前前缀锚点资格 |
| Pi coding-agent | 同一协议包处理缓存；摘要另建请求且 cacheRetention=none | 最近有效 usage + 尾部粗估；本模块使用 JS length / 4 向上取整 | canonical projection 检查 context_edit/compaction，旧锚点失效后重估 |
| Grow | 按 timeline、分支、endpoint、模型等生成稳定 cache key；native continuation 单独管理 | UTF-8 bytes / 4 向下取整，再用 usage 与完整请求 envelope 校正 | surface 增减更新压力；新请求替换 envelope 差值；冷恢复重新估算 |
| DeepSeek Harness | 稳定 system 与运行事实分开；摘要请求保留原 system/tools/历史结构前缀 | TokenMeter 按 route 重定价，匹配请求 header 的 usage 锚点 + 有符号增量 | header 不同重估；图片/文件采用 route 价格；摘要与历史修改有明确计量边界 |

这些都是启发式与实际 usage 的混合方法，不是“每次在客户端精确运行目标模型 tokenizer”。

## 3. Pi：缓存选项在协议层，估算在各运行时

### 3.1 缓存具体怎样进入请求

Responses 实现把 sessionId 转成 `prompt_cache_key`；根据兼容配置映射保留选项。`cacheRetention=none` 时不发送该 key。源码还区分 retention 与 explicit cache mode，说明“关闭本地缓存选项”不能一概写成“远端绝不会缓存”。[Responses 请求构造](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/api/openai-responses.ts#L117-L134)、[请求字段](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/api/openai-responses.ts#L350-L365)。

Messages 实现在 system、允许标记的最后一个 tool，以及转换后的最后一条 user/system 消息的合适内容块上设置 `cache_control`。none 不添加标记；long 在能力允许时附带较长 TTL。具体标记位置影响共享前缀，不能只看是否传入一个 session ID。[system 与工具构造](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/api/anthropic-messages.ts#L1164-L1256)、[历史末端标记](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/api/anthropic-messages.ts#L1528-L1555)。

Pi Durable 的 `ContextRange` 是另一类缓存：同一 head 下尽量只归约新增 entry，edit/head 变化时重建。它减少本地消息组装成本，与供应商 KV cache 无关。[原始研究](../research/pi-durable/context-and-compaction.md#2-三个层次历史有效范围模型消息)。

### 3.2 Durable 与 coding-agent 不能合成一个公式

Durable 的估算可写为：

```text
有适用的 assistant usage：当前占用 ≈ usageContext + 后续消息估算 + 本次新增 system 估算
没有适用 usage：当前占用 ≈ 全部当前消息估算
```

这里 usageContext 优先取 totalTokens，否则取 Pi 已归一化的 input + output + cacheRead + cacheWrite。Pi 的 input 口径不能直接套到 Grow 或任意供应商原始 input_tokens。[Durable estimateContext](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/compaction.ts#L309-L327)。

Durable 使用的 pi-ai 估计器以 `ceil(text.length / 3.5)` 计文本，图片折成 4800 个字符单位；工具调用包含名称和参数 JSON，system 工具声明也参与估算。JavaScript length 是 UTF-16 code unit 数，不是 UTF-8 字节数或 tokenizer 数。[估计器](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/utils/estimate.ts#L14-L66)。

coding-agent 的 compaction 模块独立使用 `ceil(chars / 4)`，同样以 4800 字符单位估图片。它会检查 usage 所属 entry 是否晚于最近的 context_edit/compaction；不满足则按当前 projection 重估。源码注释把其描述为保守估计，但该系数不构成对所有语言和模型都高估的证明。[估算与锚点失效](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/compaction/compaction.ts#L193-L352)。

中文、代码、UUID、JSON schema、图片尺寸都可能改变误差。两条 Pi 路径连除数都不同，不能把“Pi 使用某个 token 公式”当作跨运行时事实。

### 3.3 阈值和摘要请求

Durable 默认预留 16384 token，保留近期原文预算 20000，提前 32768 token 启动后台压缩：阻塞线为 `window - reserve`，后台线再减 backgroundTokens。coding-agent 的自动判断使用 `window - reserveTokens`，但执行与上下文提交路径不同。[阈值及运行时差异](../research/pi-durable/context-and-compaction.md)。

两者摘要路径都把历史组织为独立摘要输入，并设置 cacheRetention=none。这种方式便于约束摘要输出，代价是没有沿用主请求原始 wire 前缀来争取缓存。不能由此推断所有摘要请求都产生相同费用。[Durable 摘要](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/compaction.ts#L157-L184)、[coding-agent 摘要调用链](../research/pi-coding-agent/input-to-completion.md)。

## 4. Grow：完整请求计量与稳定缓存路由

### 4.1 Cache key 不是每轮随机值

Grow 的正常请求 key 由 timeline ID、最近 rewind 分支锚点、backend、base URL、模型名和 epoch nonce 组合后哈希。普通追加保持 key 不变；fork、rewind 或路由变化能够分开缓存路由。它没有只用“模型显示名”作为缓存身份。[request_builder](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/actor/request_builder.rs#L224-L284)。

key 是路由提示，实际前缀仍需一致。工具 schema 保持稳定、将变动事实放到后部可以减少前缀变化，但当前权限仍在 dispatch 检查，不能为了缓存保留已撤销的可执行权限。[工具准备与缓存](../research/grow/input-to-completion.md)。

native continuation 是单独的 route 状态。冷恢复不会从普通历史自动恢复这些原生片段；surface replacement 和相关恢复路径会重置它。不能把“key 保留”解释成“模型续接状态可持久恢复”。[上下文研究 §7](../research/grow/context-and-compaction.md)。

### 4.2 粗估与 envelope 校正

基础估计是 Rust 字符串 UTF-8 字节数整除 4，图片约 765 token。短文本可能估成 0；它与 JS length / 4 在中文和 emoji 上不同。[token-estimation](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/token-estimation/src/lib.rs#L8-L35)。

Grow 还估算 tool definitions、tool choice、输出 JSON schema 和 native continuation。只统计 Surface 消息会漏掉这些请求内容。[完整请求估算](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/actor/state.rs#L28-L208)。

令 P 为当前上下文压力，S 为消息估算，R 为完整请求估算。更新过程是：

```text
消息改变：P += S_new - S_old
重新构造请求：先撤掉旧的 (R_old - S_old)，再加新的 (R_new - S_new)
收到可信 usage：重新建立实际计量锚点
```

它保留了估计之外的请求开销，避免每次构造请求重复累加工具 schema。usage 低于最低可信估值时不会把压力骤降；冷恢复则从当前消息重新初始化投影，不把历史账单当作当前请求锚点。[投影更新](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/actor/mutations.rs#L990-L1049)、[usage 下限检查](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/actor/mutations.rs#L502-L522)。

默认预压缩与硬阈值是窗口的 70%/80%，不是输出预算和余量的通用正确比例。完整策略还包含裁剪、异步摘要与同步超限恢复，复杂度显著高于单一估计函数。[完整预算与压缩分析](../research/grow/context-and-compaction.md)。

Grow 将 prompt_tokens 归一为完整输入，包括 cache read/write；cached_prompt_tokens 是其中子集，并用 known 标记区分缺失和零。这个字段定义尤其值得保留，避免重复加缓存或把未报告当作未命中。[usage 类型](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/sampling-types/src/conversation.rs#L2170-L2206)。

## 5. DeepSeek Harness：按实际路由计价，摘要也考虑前缀

### 5.1 摘要请求保留原始结构

摘要输入从 session 取原 system head、工具 schema 和选中的历史消息，按原顺序组织，再在尾部加入摘要指令。它没有先换成一套全新的 summarizer system 再扁平化所有历史。这给同路由、同序列化的共同前缀留下缓存机会。[buildSummarizationInput](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/region.ts#L532-L562)。

但这不是无条件收益：保留工具 schema 增加请求体，原 system 可能影响摘要；选择非头部区间、更换摘要模型或改变 wire 序列化都可能破坏共同前缀。相关测试验证请求结构，不验证真实缓存命中率。[原始摘要缓存分析](../research/deepseek-harness/context-and-compaction.md)、[稳定指令与运行事实分离](../research/deepseek-harness/prompt-assembly-and-cache.md)。

### 5.2 TokenMeter 的锚点要匹配请求 header

`measure` 先按照当前 route 重新计量输入。只有当前 canonical header 与锚点相同，才使用对应锚点；usage 不低于完整锚点估值时采用 usage，否则仍使用估值。随后加当前 surface 相对锚点的有符号变化。header 不同则重估全请求，避免模型、工具或路由变化后沿用旧开销。[TokenMeter.measure](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/token-meter/src/index.ts#L146-L190)。

图片和文件另有 route pricing：用当前协议的视觉价或实际文件 handle 文本替换固定结构估值。历史 projection 的稳定估值、请求准入值和 UI 分类值是不同对象，不能因为都叫 tokens 就相互替代。[图片/文件计价及测试依据](../research/deepseek-harness/context-and-compaction.md)。

压缩阈值明确扣除输出预算：

```text
W = 模型上下文窗口；O = 本次输出预留；H = 安全余量
messageBudget = W - O
threshold = floor(min(W * ratio, W - O - H))
```

剩余预算不合法就报配置错误。这个公式比固定“到 80% 压缩”更明确，但默认余量不能照搬到所有窗口。它仍是预估，不是所有请求的精确准入证明。[resolveCompactSpec](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/config.ts#L153-L215)。

## 6. 对 Solaris 的分析建议

当前三语言已有逐 attempt 的 input/output/cacheRead/cacheWrite/reasoning usage 观测，以及协议转换后请求 UTF-8 字节数除以 3 向上取整的本地输入估值。该观测不代表 Solaris 提供 cache-control/cache-key，也没有按命中情况统计的远端 report。以下仍是缓存控制与估算校正的下一步设计输入，不需要引入独立缓存服务或复杂投影框架。

1. **缓存围绕实际请求前缀设计。** 固定指令、工具 schema 与稳定知识保持确定顺序，动态时间、告警数据、调查结果放在后部。同一 conversation 的请求使用稳定的缓存身份；endpoint、模型、配置版本及 BYOK 归属变化要隔离。cache key 不包含 secret，也不作为授权凭据。不要默认父子 agent 具有可共享的完整前缀。
2. **能力放在 endpoint 协议实现中。** Responses 的 key 与 Messages 的 cache control 分别映射，不要求第四种 endpoint 必须支持同样的缓存字段。未配置或不支持时正常请求仍可执行；保留期限不是服务保证，缓存不可用不能影响正确性。
3. **统一 usage 口径。** 建议 input 表示完整输入；cacheRead/cacheWrite 是可选分项，已经包含在 input 中，不能再次相加。output 是否含 reasoning 由协议归一，未知字段保持缺省。当前已有上述字段及逐 attempt 观测；若要评估缓存控制收益，仍需区分服务报告的 usage 与客户端控制字段，并验证真实 endpoint 报告口径。错误或未被业务接纳的请求也可能消耗 token。
4. **估算完整请求。** 消息、system、工具 schema、输出 schema、协议必要包装都进入估算，不能只数聊天文本。优先使用已确认适配的 tokenizer/官方计数能力；否则使用明确标注的粗估和余量，不宣称 chars/4 对中文保守。无需为所有供应商打包 tokenizer，也不必每次请求都多发一次远端计数。
5. **使用 usage 校正，但限定锚点。** 最小方案可采用“相同配置、同一有效前缀的 usage + 新增内容估算”。摘要、消息编辑、模型或工具变更后废弃旧锚点并重估。不要为了保留锚点复制 Grow 的完整有符号 projection 或 DeepSeek 的 shadow-price 协议。
6. **压缩看剩余预算。** 显式预留本次输出和安全余量；压缩后重新估算。原 system、工具和必须保留输入已经超预算时，摘要历史不能解决，应直接拒绝或缩小输入。服务端 context overflow 仍需走有限恢复路径，本地“未超窗”不是保证。

摘要缓存值得单独权衡。Solaris 当前阻塞摘要请求不开放工具，不能一边删除工具 schema，一边承诺保留原请求完整缓存前缀。若以后实测摘要成本显著，再研究保留 schema 但禁止执行的方案，并核对是否改变原协议前缀和模型行为。

三种 channel 的收益也不同：告警研判与 NL2SQL 常只有一次生成，更依赖跨请求共同指令/schema 是否有实际命中；威胁狩猎的连续工具往返更适合保持同一对话前缀。不能为了追求缓存而把不同用户、不同授权材料或无关 session 合并成一个上下文。

## 7. 如何验证收益和误差

用同一 endpoint、模型与权限范围构造连续请求，分别改变尾部、system、工具顺序、模型、压缩摘要及子 agent 指令。记录实际输入、缓存读写、输出、首 token 延迟及本地估值；供应商不报告缓存字段时，标记不可观测，不把低延迟当命中证据。

token 误差至少覆盖中文、英文、代码、长 JSON/schema、大型工具结果和当前支持的图片模式。比较的是完整请求估值与协议归一后的 usage，分别记录首次请求、追加、压缩后和冷恢复后的误差。费用、上下文压力与缓存命中分别统计，不用同一个 totalTokens 解释三件事。

本轮没有测量上述指标。现有证据足以比较实现方式，不足以给出哪一个项目“缓存命中率最高”或“token 预估最准”的排名。
