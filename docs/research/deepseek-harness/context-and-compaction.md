# DeepSeek Harness：上下文计量、压缩与重试边界的历史审计

## 范围与证据强度

- 审计基线：[`571902028a75c64c1d767f4ae5fd099485f0ddf0`](https://github.com/deepseek-ai/deepseek-harness/commit/571902028a75c64c1d767f4ae5fd099485f0ddf0)。读取时已确认工作树 HEAD 为该值，仓库由 shallow 补齐为完整历史；本文未修改该仓库。
- 历史筛选：沿当前 `packages/compaction/`、历史 `packages/compact/`、`packages/llm/token-meter/` 查询 HEAD 可达的非 merge 提交，共 319 条路径命中；再按功能变更、修复及真实循环回归测试筛选，并用 `git blame` 追跨目录演变。319 条不是逐条完整 diff 审阅数量；release、机械改名、翻译提交大多只用于定位。
- 以下重点案例读取了具体提交相对 parent 的 diff、固定 HEAD 实现与相应测试断言。历史与当前语义不一致时明确区分；commit 标题、说明中的性能或真实事故描述不被单独当作验证结论。
- 各节“历史证据 / 当前实现 / 回归资产”是直接代码证据；“代价与残余风险 / 可借鉴点”包含明确机制限制与静态推论，不等于线上故障复现或已确认的新漏洞。
- 仅静态审计。未安装依赖、运行仓库代码、执行单元测试、调用真实模型或测量 KV-cache 命中率。“测试”指已阅读的回归资产，不代表本次测试通过。

## 先看结论

这里最值得学习的不是“达到 80% 就 summarize”，而是以下不变量：

1. 压力计量必须与实际路由、输出预留、图片/文件投影使用相同口径；显示用投影可以有损，准入/压缩决策不能直接复用它。
2. token usage 锚点是“真正发出的输入 + 原始 provider 输出”，不是 step 开始时的历史，也不是后来改写后的 assistant 节点。
3. 选区是当前 surface 的位置区间；事件 seq 只是身份。压缩后的 seq 可以倒序，工具调用配对不能依赖旧 step marker。
4. 压缩与恢复是可部分提交的过程。先写入日志的 prune/offload 不随摘要失败或取消回滚；重试必须证明发生了有效变化，取消必须在变化前后分开定义。
5. 摘要成功不等于压缩成功。完整 checkpoint 包装必须严格变小，截断输出必须拒绝；主请求随后还必须重新建立 prompt/runtime-context。

## 1. 预算错误：按整个 context window 算阈值，可能永远赶不上服务端拒绝

**历史证据。** [`0fadb08fbdd3316c4605fc4e6be96cb9990b56c6`](https://github.com/deepseek-ai/deepseek-harness/commit/0fadb08fbdd3316c4605fc4e6be96cb9990b56c6) 的 parent 用 `floor(contextWindow * thresholdRatio)`，未扣请求的 `maxTokens`；修复首先改为 message budget。[`555b664b08db05e1cf8eeebb7eb00960ddf785b7`](https://github.com/deepseek-ai/deepseek-harness/commit/555b664b08db05e1cf8eeebb7eb00960ddf785b7) 又把策略收敛为“window 比例与 output+headroom 后余量的较小值”。[`ec7030afd3643773a96198f9d1c8e9c7fc5e3da1`](https://github.com/deepseek-ai/deepseek-harness/commit/ec7030afd3643773a96198f9d1c8e9c7fc5e3da1) 将默认摘要输出上限从 8192 改为 headroom，并处理逐模型覆盖继承。

**根因。** 输入与输出共享容量，只用 `W × ratio` 等于假设输出免费。即使初次修复为 `(W-O) × ratio`，也没有显式表达摘要过程和下一步增长所需余量。输出 cap 还可能被路由中间件改写，不能只读 AgentOptions。

**当前实现。** [resolveCompactSpec](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/config.ts#L153-L215) 的公式为：`messageBudget=W-O`；`pressureBudget=W-O-H`；`threshold=floor(min(W×ratio, pressureBudget))`；比例 retention 按 `W-O` 缩放。要求 `retainTokens < threshold`，预算耗尽即报错。[reservedCompletionTokens](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/index.ts#L59-L69) 优先读 durable request header，缺省才用 adapter 默认 cap。默认 `H=65536`、summary cap 默认等于 H，见 [resolveConfig](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/config.ts#L68-L109)。

**回归资产。** [默认摘要 cap、64K headroom、零/非法余量及 retention 等值测试](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/compaction-basic.spec.ts#L328-L468)；[routed envelope reserve 与 adapter fallback 测试](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/compaction-basic.spec.ts#L645-L690)。`snapshots/session/compaction-output-reserve/` 和 `compaction-summary-headroom/` 是相应持久化重放场景。

**代价与残余风险。** 更早摘要意味着更多辅助调用和更早丢失原文；小窗口模型可能被默认 64K headroom 直接耗尽，必须按 route 配置。当前 pre-step 在新 user 输入准入前计量，且没有 durable route 时返回 null，因此不能理解为对任意首次超大输入的硬准入限制。单个不可拆 retained 单元或过大的 system/tools 本身也不能靠摘要旧历史解决。

**可借鉴点与适用前提。** 对于共享输入/输出窗口且支持动态路由的 agent，W/O/H 的来源应可解释；超大新输入、换模型、请求级 cap 覆盖与 H=0 是独立场景。64K 是该仓库默认策略，不具有普适性。

## 2. usage 锚点错误：成功请求的输入被再次算作增长

**历史证据。** [`1adcd8203a7a3ef1c7875835d29f7f55347733de`](https://github.com/deepseek-ai/deepseek-harness/commit/1adcd8203a7a3ef1c7875835d29f7f55347733de) 删除 `stepStart.nodes`，从 step/start 取快照改为 assistant/message 提交前取 `state.surface`。这是时序修复，不是调整 tokenizer 系数。更早的 [`06e0450b8d8aae6f107818f4a29667c641af44c9`](https://github.com/deepseek-ai/deepseek-harness/commit/06e0450b8d8aae6f107818f4a29667c641af44c9) 加了“reported usage 不得低于同口径估算锚点”的条件。

**根因。** loop 先写 step/start，之后才准入 system/user。旧快照漏掉这些输入，而 provider usage 已包含它们；随后 surface delta 又把它们加一次。重试替换 prompt 会进一步制造错误正/负 delta。另一个独立问题是：低 usage 锚加上较大的负 heuristic delta，可能把仍非空的上下文算成零。

**当前实现。** [TokenMeter._foldEvent](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/token-meter/src/index.ts#L292-L328) 在 assistant 提交前记录全部输入节点；provider 输出从原始 embedded stream 重建，避免耐久输出 rewrite 改写 usage 的含义。[TokenMeter.measure](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/token-meter/src/index.ts#L146-L190) 仅在 canonical header 相同且 usage ≥ 估算锚时复用 usage，再加当前 surface 与锚的 signed delta；header 改变则重估全部请求。

**回归资产。** [counts initial and replaced prompts once](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/compaction-loop-repro.spec.ts#L298-L369) 真 loop 覆盖初始、增长、缩短、清空 prompt、same-step retry、中间件配置、eager meter 与 fresh seeded replay；核心断言是每次成功后 baseline=1110、delta=0、total=1110。[durable rewrite 与低 usage 锚](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/token-meter/tests/token-meter.spec.ts#L294-L343) 对低 usage 27 加负 delta 本会变负的反例，要求剩余 pressure >0。

**代价与残余风险。** 保守选择可能高估实际 tokenizer，产生提前压缩；`measure()` 仍需对当前与锚 surface 重定价并返回深拷贝，不是 O(1)。usage 与 heuristic 混合估算不是精确 tokenizer，也不是费用账单；必须保留口径标签。

**可借鉴点与适用前提。** 对采用 usage 加增量估算的实现，“成功输出未被改写时 delta=0”是可复用的不变量。消费账单 usage 与预测下一次请求占用具有不同语义。

## 3. 多模态的双口径：路由价格用于收缩，固定价格用于可重放减账

**历史证据。** [`42164508c86a37e8da2ca9d213ee9dbfce8353ea`](https://github.com/deepseek-ai/deepseek-harness/commit/42164508c86a37e8da2ca9d213ee9dbfce8353ea) 引入按路由计算图片压力；紧接的 [`5183bc2b652f324a5e30fd52aa70e68e7ce84d92`](https://github.com/deepseek-ai/deepseek-harness/commit/5183bc2b652f324a5e30fd52aa70e68e7ce84d92) 修正摘要收缩比较：此前虽然选区按 route 定价，但仍与 `shadowedTokenCount` 固定 heuristic 比，可能拒绝真正降低视觉 token 的摘要。

**根因。** 同一个“token count”被误用于两个用途：主请求 admission 看实际 route 对图片的收费；持久化 scalar projection 只能用统一固定估算做加减。短图片消息的结构价可能低于一段摘要，但视觉价远高于摘要。

**当前实现。** [priceSurface](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/token-meter/src/route-pricing.ts#L30-L76) 用实际文件 handle 文本替换 file 结构价，用 `visualTokens + text` 替换 image 结构价，且检查 occurrence 数量一致。[prepareCompaction](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/region.ts#L360-L382) 同时保存 `shadowedTokenCount`（heuristic）和 `shadowedRouteTokenCount`（route）；[framed shrink gate](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/region.ts#L410-L421) 将完整 text checkpoint 价与 route 价比较，日志仍记 heuristic。

**回归资产。** [图片选区：摘要大于 heuristic 但小于 route price](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/compaction-basic.spec.ts#L2262-L2318) 显式断言 `framed > image.heuristicTokens` 且 `< image.tokens`，压缩仍成功、日志仍保留 heuristic shadow price。[file/image route pricing tests](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/token-meter/tests/route-pricing.spec.ts#L119-L294) 覆盖换 route、offload、相同 attachment 的不同 occurrence、tool-result 图片与错误 price 数量。

**代价与残余风险。** 两个计量口径增加概念负担；没有 adapter pricing 的 route 仍退回固定 heuristic。UI breakdown 与真正 admission 可能不同，不能用“显示百分比降低了多少”验证 provider 请求一定变小。

**可借鉴点与适用前提。** 当同时需要 replay、路由准入与计费时，`heuristicTokens`、`routeInputTokens`、`providerUsage` 的显式区分能够避免口径混用。

## 4. 摘要并非压缩：包装、截断、尾部保留都会破坏收敛

**历史证据。** [`1808570933d866ec5c7ceff83181e0456f3ddaf6`](https://github.com/deepseek-ai/deepseek-harness/commit/1808570933d866ec5c7ceff83181e0456f3ddaf6) 增加严格收缩检查、有限多次压缩和失败处理；[`b0eae94fc8062ab66d4776f32e484c2f7eaa1029`](https://github.com/deepseek-ai/deepseek-harness/commit/b0eae94fc8062ab66d4776f32e484c2f7eaa1029) 又发现比较 raw summary 不够，改为比较包含 preamble/tags 的 framed summary。

**根因。** 一个更短的模型输出，包上说明文字与角色开销后仍可能更大；即使一次变小，尾部保留加 system/tools 也可能让总量依然超阈值。`finish=max-tokens` 是不完整 checkpoint，不应因为已有部分文本就当成功。

**当前实现。** [summarizeCompaction](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/region.ts#L410-L421) 对最终 UserMessage 做严格 `<` 比较。[compactIfNeeded 收敛循环](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/index.ts#L329-L346) 每次提交后重新 measure，至多 `compactionRetries+1` 次仍超标即抛错。[summarizeWithLlm / finishError / summaryText](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/summarizer.ts#L163-L220) 拒绝空文本、max-token finish 与 image output；只取 text 做 checkpoint，保留 rawOutput 另作调用记录。

**回归资产。** [shrinking checkpoint 仍超阈值的有界重试](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/compaction-basic.spec.ts#L863-L878)；[完整包装不变小则不落 summary](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/compaction-basic.spec.ts#L1276-L1290)；同文件的 [终态错误、空/仅 reasoning 与 image 输出拒绝](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/compaction-basic.spec.ts#L1600-L1671)。

**代价与残余风险。** 严格拒绝防止无意义重写，却可能使极短选区没有任何可接受摘要；收缩是 token 性质，不保证语义完整。默认 summarizer 的 prompt 要求固定章节，但实现没有验证每节都出现。自动 pressure listener 捕获失败后继续 turn，因此这是维护策略，不是硬拒绝所有超预算请求。

**可借鉴点与适用前提。** 如果压缩结果会替换原始模型输入，包装后的实际价格与语义完整度是两个独立验证维度；“有摘要文本”或“比原文短”不足以证明可安全提交。

## 5. 选区不等于 seq 区间：工具配对必须按当前 surface 判断

**历史证据。** [`d6da8ca29aa027df8928f0cdb60e583899b17fb5`](https://github.com/deepseek-ai/deepseek-harness/commit/d6da8ca29aa027df8928f0cdb60e583899b17fb5) 用当前 surface 的 tool-call/result balance 替代历史 step-marker 对齐，并把自动压缩放在 pre-step。[`f9870325b276271a992d8b37ba3e331398a25492`](https://github.com/deepseek-ai/deepseek-harness/commit/f9870325b276271a992d8b37ba3e331398a25492) 则修正旧格式 migration validator，移除 `start > end` 数值判断。

**根因。** 替换操作把新的高 seq 节点放回旧位置，surface 可从 `[1,2,3]` 变成 `[4,3]`。再次压缩 `[4,3]` 在位置上合法，按 seq 数值则“倒序”。checkpoint 也不再天然拥有原 step 边界；若切在 assistant tool-call 与结果之间，请求结构就被破坏。

**当前实现。** [selectCompactableRange](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/region.ts#L117-L154) 从尾部按 route 价保留，并向前扩大 retained 部分直到配对完整；保留 node0 system。即使 `retainTokens=0` 也从最后一个节点开始，保留至少一个完整尾部单元。[validateSurfaceRegion](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/region.ts#L337-L357) 比较 `indexOf(start/end)` 并检查两边 balanced。[eventDelta / balanceCache](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction/src/tool-pairing.ts#L28-L91) 按 surface 顺序折叠，并在 replaceGeneration 变化时重建。

**回归资产。** [retention head-ward rounding 与单工具对拒绝](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/compaction-basic.spec.ts#L879-L940)；[倒置位置及不完整工具对拒绝](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/compaction-basic.spec.ts#L1125-L1146)；migration 的 [下降 seq 的 compaction span](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/session/session-format-v0-to-v1/tests/relationships.spec.ts#L112-L155)；真实循环 [新 checkpoint 两侧均 balanced](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/compaction-loop-repro.spec.ts#L264-L292)。

**代价与残余风险。** retained budget 是下限，不是上限；一个巨大工具单元会让可压缩范围为空。pairing helper 计算的是数量平衡，不应被误认为完整 callId 合法性校验，后者依赖 Session 的其他验证。

**可借鉴点与适用前提。** 有事件日志与可改写模型历史的系统，需要区分 event identity、log offset、surface position；非单调 seq、多 tool call 与取消补结果分别暴露不同边界。

## 6. 重试需要进展证据：摘要失败，但已写入日志 prune 仍可救主请求

**历史证据。** [`171bae5c20ee23abfafaf7a244e13ce1a2692649`](https://github.com/deepseek-ai/deepseek-harness/commit/171bae5c20ee23abfafaf7a244e13ce1a2692649) 把 generation 快照移到恢复前；catch 分支在 durable replacement 已发生时也允许 retry。[`3b0b0cefebb82901ed27ef64c0f4ff1d233ff54a`](https://github.com/deepseek-ai/deepseek-harness/commit/3b0b0cefebb82901ed27ef64c0f4ff1d233ff54a) 区分 overflow 与 transient failure 的预算，避免前一次不同原因失败耗尽另一类恢复机会。

**根因。** “压缩调用抛异常”不等于“上下文没有变”。无需模型的 prune 先写入日志，summary 后失败；旧策略丢掉这个已完成的改善。反方向则不能仅凭恢复函数返回 success 就无限重试同一个请求。

**当前实现。** [_registerAutomaticCompaction 的 overflow handler](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/index.ts#L177-L233) 只接 canonical context overflow，按 Agent 计数；需要 `replaceGeneration` 真正增加且 signal 未取消。成功 assistant/message 与 idle 都重置 overflow budget。先 prune 后 summary 的 catch 若有 generation 进展，仍 retry；没有进展则保留原 provider error。[pruneSession](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-tool-result-pruner/src/index.ts#L136-L181) 逐条同步提交，后续失败不撤销之前 replacement。

**回归资产。** [prune 后 summary 失败及取消的成对测试](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/compaction-basic.spec.ts#L1891-L1936)：同样 generation=1，未取消则 recover=true，取消则 false。[overflow→transient→success 真实循环](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/compaction-loop-repro.spec.ts#L454-L489) 断言三次主请求、一次摘要、仅一次 transient retry 事件。

**代价与残余风险。** 事务具有部分提交语义；取消不会恢复被 prune 的原始模型 surface，原事件仍在日志。generation 增长是结构进展证据，并不等价于一定足够小，故仍需要独立 cap。取消发生于不合作的自动 summarizer 返回前后，当前可能已落 checkpoint，但禁止主请求 retry；[取消时 generation 仍增加的明确断言](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/compaction-basic.spec.ts#L2099-L2108) 固定了这点。

**可借鉴点与适用前提。** 当恢复会改写模型历史时，进展证据、已提交事实和取消时点共同决定能否重试；独立 failure class 预算可避免不同恢复机制相互耗尽机会。

## 7. 压缩后只重发旧请求不够：same-step retry 也要重建系统输入

**历史证据。** [`425a0a55e31e5684bbeb64f336594e2e76316261`](https://github.com/deepseek-ai/deepseek-harness/commit/425a0a55e31e5684bbeb64f336594e2e76316261) 把 systemPrompt.project 从 `if(firstAttempt)` 移到重试循环内。[`df655fd11e4a5651ff6ebb9690a1393de4db70d7`](https://github.com/deepseek-ai/deepseek-harness/commit/df655fd11e4a5651ff6ebb9690a1393de4db70d7) 再将 runtime-context 的投影安排到 pre-step middleware 之后，并在 request admission 前补齐；后续 [`9c679b21f491af8fd2fa1ce8a9c9d7819650ee24`](https://github.com/deepseek-ai/deepseek-harness/commit/9c679b21f491af8fd2fa1ce8a9c9d7819650ee24) 刷新实际准入时上下文。

**根因。** 压缩改写 surface 后，旧请求系列与 prompt baseline 失效；如果重试只重新 derive messages，却跳过 prompt/runtime projection，被压掉的必要信息会继续缺失。特别是 cwd 这类运行事实，不能靠摘要偶然记住。

**当前实现。** [preStep](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/agent.ts#L267-L287) 在 middleware 结束处计算 runtime context；[step 的每次 attempt](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/agent.ts#L400-L442) 根据 contentGeneration 变化重新启动系统 prompt series，每次刷新 runtime context，但只在 firstAttempt 准入原 user messages，避免重试复制用户输入。

**回归资产。** [same-step compaction 的新 request series](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/tests/request-reconstruction.spec.ts#L541-L585)；[真实 proactive compaction 后 cwd 仍在两次主请求](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/runtime-context-admission.spec.ts#L41-L80) 明确断言旧 runtime context 被 summary shadow，但新快照重新写入日志，user 消息仍只有一条。

**代价与残余风险。** 重新建立基线会损失部分 prefix-cache 连续性；每 attempt 需要区分稳定 prompt 与即时 runtime 事实。这里仅覆盖压缩触发链，通用 prompt/cache 与工作目录准入的细节由独立报告展开。

**可借鉴点与适用前提。** 对于 same-step surface 修复，可重入 request 构造能从 durable truth 恢复完整输入；直接保存旧 messages 数组重发不适用于这种历史改写。

## 8. 并发压缩不是一个布尔锁：要同时保护所选历史、准入与耐久完成点

**历史证据。** [`5261ebab383a3e33fba7546844bbd023b22f0e16`](https://github.com/deepseek-ai/deepseek-harness/commit/5261ebab383a3e33fba7546844bbd023b22f0e16) 把“任何 logRevision 变化都拒绝”改为只 fence surface，避免无关日志使昂贵摘要失效。[`faac9b4fd5ae5ea68005c8492b36f76529a2085e`](https://github.com/deepseek-ai/deepseek-harness/commit/faac9b4fd5ae5ea68005c8492b36f76529a2085e) 引入 bracket-first manual compaction、selected-span 稳定性、独立 flush 与错误分类。

**根因。** async summary 期间可能有新消息、日志记录、竞争 replacement、取消以及磁盘失败。过宽的全日志锁误拒绝，过窄的只看 endpoints 又会漏掉中间节点被改写。仅有运行中布尔值也无法解释恢复后遗留 start marker。

**当前实现。** [compactNow](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/index.ts#L383-L434) 通过 agent.runMaintenance 占住下一 turn 的准入；[compactSurfaceRegion](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/region.ts#L173-L275) 在第一次 await 前同步写 compaction/start，提交 summary+replacement 后只尝试一次 end；closed 后才 flush。manual 验证 selected span，automatic 验证整个 surface，见 [两种 stability checks](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/region.ts#L430-L467)。选区的完整 seq 数组、连续性、配对及当前价均重检。

**回归资产。** [start < summary < end < flush < next turn](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/manual-compaction.spec.ts#L264-L305)；[中间节点及晚 microtask replacement 拒绝](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/manual-compaction.spec.ts#L537-L615)；[end/commit/flush 失败分类](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/manual-compaction.spec.ts#L618-L752)；[取消原因与 flush 等待顺序](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/manual-compaction.spec.ts#L786-L859)。

**代价与残余风险。** 这不是数据库原子回滚：body 已提交但 end/flush 失败时，调用仍失败；取消在 flush 期间到达也要等 flush 结束才释放 admission。保留失败 bracket 增加日志量，却能解释结果不确定性。manual 的“idle”是没有 turn 在跑，但维护期间仍会接收并排队新输入。

**可借鉴点与适用前提。** 若日志提交与磁盘确认分离，未提交、部分提交、已提交但耐久确认失败是不同结果；rejected promise 本身不能证明“没有发生压缩”。

## 9. 恢复锁必须有代际：fork/reload 继承的 orphan 不能永久锁死新会话

**历史证据。** bracket-first 实现 [`faac9b4fd5ae5ea68005c8492b36f76529a2085e`](https://github.com/deepseek-ai/deepseek-harness/commit/faac9b4fd5ae5ea68005c8492b36f76529a2085e) 就引入 seed boundary；[`8696ec6cefd31344b9bb86c99369da133e764bd8`](https://github.com/deepseek-ai/deepseek-harness/commit/8696ec6cefd31344b9bb86c99369da133e764bd8) 为 exact-prefix fork 新增“cut 在 compaction/start 之后”的回归，证明不靠伪造 compaction/end 解锁。

**根因。** 活跃实例的 unmatched start 必须阻止第二个压缩；同一个 marker 被复制进新生命周期时，原执行者已经不存在。只按 start/end 配对检查会把历史中断变成永续锁；随意补 end 又会伪造完成事实。

**当前实现。** [assertCompactionInactive](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/region.ts#L301-L333) 只有 `latestEndSeedSeq > unmatchedStart.seq` 才将它视为旧生命周期。[inspectCompactionEntryState](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/region.ts#L565-L599) 独立扫描 open turn、compaction bracket 与 end-seed，避免先遇到已修复 turn 就漏掉旧 orphan。

**回归资产。** [live orphan、旧 seed orphan、mid-turn fork 与独立扫描](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/manual-compaction.spec.ts#L448-L517)；fork 测试断言 seed 没有 synthetic compaction/end，只有 forked turn/end，child 仍可 compact。

**代价与残余风险。** seed boundary 是信任与生命周期解释点，必须只由受控构造路径产生。它不能证明旧摘要成功，也不能恢复丢失的语义，只说明旧锁不再有活跃 owner。

**可借鉴点与适用前提。** 若锁会被持久化或复制到 fork，生命周期代际与 owner 失效规则比单一布尔值更能解释恢复状态。更完整 session 修复由持久化专题报告覆盖。

## 10. 图片 offload 也会在摘要里失败，且取消点决定未来能否再看见图片

**历史证据。** [`b5e7fca4a53892b7c26eaca7c7d1fe1b91229fa1`](https://github.com/deepseek-ai/deepseek-harness/commit/b5e7fca4a53892b7c26eaca7c7d1fe1b91229fa1) 从替换原消息转为记录明确 image/offload occurrence 决策。[`debb4b9a9c14e87f0a9bc66c2cd99d8146c30057`](https://github.com/deepseek-ai/deepseek-harness/commit/debb4b9a9c14e87f0a9bc66c2cd99d8146c30057) 将恢复扩展到 summary 请求，重新 derive 和 reprice。[`73e10fb80c439cb2024709003f1717506fa3f89e`](https://github.com/deepseek-ai/deepseek-harness/commit/73e10fb80c439cb2024709003f1717506fa3f89e) 修正 catch 中的取消处理，保留 summary error 的诊断。最新 [`b56042399506a4d26c0774ed21b900d3cbfa2edf`](https://github.com/deepseek-ai/deepseek-harness/commit/b56042399506a4d26c0774ed21b900d3cbfa2edf) 给主请求恢复补上 `signal.aborted`，防止失败 attempt 结算 listener 取消后仍永久遗漏图片。

**根因。** 主对话可容纳图片，不代表选用的摘要 route 也能容纳；仅挂 `agent/request-error` 漏掉辅助调用。offload 的数据是 occurrence，不是 attachment ID：同一图片出现两次可以只丢较早一次。取消与 durable append 同步 listener 交错时，“请求没重试”并不保证“没修改历史投影”。

**当前实现。** [agent 与 summary 双恢复 listener](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-image-offload/src/index.ts#L25-L40)；[offloadOldestImages](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-image-offload/src/image-offload.ts#L16-L45) 仅遍历此次请求顺序中的 user/tool result，跳过已 offloaded occurrence，追加一个决策事件。[summary recovery loop](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/region.ts#L387-L408) 先验证稳定性，再恢复，再重建选区与价格。原图片消息保持不变，后续 model input 投影为遗漏状态。

**回归资产。** [更紧 summary budget、范围限定、后续失败和取消](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-image-offload/tests/image-offload.spec.ts#L136-L224)；[取消前后双真实循环测试](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-image-offload/tests/image-offload.spec.ts#L226-L267)：attempt settlement 取消时 decisions=[]、后续 turn 仍含原图；offload 写入日志后取消时 decisions=1、不 retry、后续 turn 保留已遗漏状态。[offload 后 repricing 与旧 usage anchor 保持不变](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/token-meter/tests/route-pricing.spec.ts#L206-L276)。

**代价与残余风险。** offload 是永久模型可见性变化，后续换成更大视觉模型也不会自动恢复；原始附件仍在，不等于模型还看得见。恢复循环没有固定 summary retry cap，内置 offload 依靠“有限 retained 图片且每次去掉至少一个”终止；第三方 `compaction/summary-error` listener 若错误返回 true 却不进展，可能造成无限循环，这属于扩展契约风险而非本次复现漏洞。

**可借鉴点与适用前提。** 可扩展恢复链依赖可验证的单调进展；事件化视图降级能够保留原消息及决策解释。同步事件回调取消与 await 期间取消是不同竞态。

## 11. 有界 UI 计量与完整压缩决策计量必须拆开：历史兼容会主动接受漂移

**历史证据。** [`59df683ef137de126f267a00fce7e05dea3260f8`](https://github.com/deepseek-ai/deepseek-harness/commit/59df683ef137de126f267a00fce7e05dea3260f8) 为持久化 projection checkpoint 引入 shadow-price：紧邻 replacement 的 compaction event 写旧区间固定价，投影只存总量和一个 claim。当天的 [`ed8431cdd025ba08121cf307000a6e2d8014dafa`](https://github.com/deepseek-ai/deepseek-harness/commit/ed8431cdd025ba08121cf307000a6e2d8014dafa) 又把“没有 claim 就抛错”改为零 delta，以容纳旧日志。最新 [`33c37200f8df66e6f73739476790afaa3580ef81`](https://github.com/deepseek-ai/deepseek-harness/commit/33c37200f8df66e6f73739476790afaa3580ef81) 将 context breakdown 从每个 surface 节点一个 entry 改为只保存 surviving system prompts + surface total，stateVersion 由 5 升到 6。

**根因。** 计算时只折叠增量，不代表持久化状态有界；若 checkpoint 仍保存全量 retained 节点，长历史会一直放大序列化和缓存成本。另一方面新 shadow-price 协议不能倒推老日志缺失的价格事实。

**当前实现。** [foldSurfaceProjection](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/token-meter/src/surface-projection.ts#L64-L95)：claim 仅对紧邻下一事件有效；无 claim replacement 返回 delta=0，有 claim 但区间不匹配抛错。[placeSurfaceEvent / withTotals](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/token-meter/src/breakdown-projection.ts#L79-L131) 只精确保存 system 位置与价；[contextBreakdownProjectionDefinition](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/token-meter/src/breakdown-projection.ts#L150-L188) stateVersion=6。最新非空 surviving system 按 surface 顺序分类为 system，其余历史 prompt 算 message。

**回归资产。** [无 claim 零 delta 与矛盾 claim 拒绝](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/token-meter/tests/context-breakdown-projection.spec.ts#L297-L326)；[随历史增长只保存 system 与 scalar](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/token-meter/tests/context-breakdown-projection.spec.ts#L386-L408)；[checkpoint 恢复与旧版本缓存丢弃](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/token-meter/tests/context-breakdown-projection.spec.ts#L422-L520)；[claim 仅下一事件有效](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/token-meter/tests/context-breakdown-projection.spec.ts#L522-L536)。

**代价与残余风险。** pressure projection 的额外状态是 O(1)，最新 breakdown 是 O(存活 system prompt 数)，不是整个上下文系统都 O(1)。无 metering 的旧 replacement 明确允许显示漂移；新自定义 producer 若漏 meter，也可能落进同一退化路径。真正 `TokenMeter.measure` 保留当前 surface 并重定价，不能把这个有损 projection 当准入真相。

**可借鉴点与适用前提。** 对长期会话，运行时热路径、持久化 checkpoint、wire payload 与显示精度是不同成本维度。缓存版本与 Session 格式版本也承担不同兼容职责。

## 12. 摘要复用 KV 前缀：省重算与保留强约束之间的取舍

**历史证据。** [`a0268d25099c50f44b988d9c093af25e0032ca1f`](https://github.com/deepseek-ai/deepseek-harness/commit/a0268d25099c50f44b988d9c093af25e0032ca1f) 的 parent 将历史 render 成一个新文本 transcript，配专用 summarizer system prompt；提交改为复用原 system、tools、message prefix，最后追加 user compaction instruction。后续 system-as-node 演变后，当前读取 surface node0 的派生消息。

**根因。** 角色、tool schema 与 system prompt 一改变，即便文本意义相同，也不是 provider 见过的请求前缀。把已有整段历史扁平化后再送摘要模型，会丢失原消息结构，无法维持该结构形成的完整共同前缀。

**当前实现。** [buildSummarizationInput](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/region.ts#L532-L562) 从 durable request tools 和选中 surface messages 重建；[summarizeWithLlm](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/summarizer.ts#L144-L179) 原消息不重排，instruction 位于最后，`purpose=compaction`，保留 rawOutput、usage 与调用 envelope。

**回归资产。** [system head/tools 的输入等价](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/compaction-basic.spec.ts#L1066-L1096)；[缺省、空与精确 system 前缀](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/compaction-basic.spec.ts#L1387-L1420)；[尾部指令与 route override 不改 prefix](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/compaction-basic.spec.ts#L1463-L1539)。这些断言证明结构复用，不能证明真实 provider cache hit 或节省百分比。

**代价与残余风险。** 保留 tools/schema 会增加辅助请求规模；原 system 约束也继续影响 summarizer。显式更换摘要 provider/model、非头部 compactRegion、已有 surface 改写或 route 特有序列化都可能削弱实际 cache 复用。默认实现不执行模型产生的 tool calls，并只提取 text，但不保证模型遵循指定章节。

**可借鉴点与适用前提。** 前缀复用在相同 route、相同序列化、真正共同前缀下才具备可测收益；结构等价测试保障 replay/debug，但不直接保障真实服务端 cache hit。

## 可借鉴的行为核对维度

以下维度来自上述实现与回归资产，适用于具有相同能力的 agent；不预设 Solaris 的需求、组织方式或实施顺序：

- 计量：usage 偏低、缺 usage、system prompt 增长/缩短/清空、同一步失败后改 prompt、换 route、文件 handle 与重复图片 occurrence。
- 预算：明确 W/O/H、请求级 cap override、小模型默认 H 不成立、精确阈值、retention==threshold、超大单个工具结果/首次输入。
- 压缩：wrapper 导致不收缩、max-token 摘要、仅 reasoning、图片输出、保留尾部不可拆、多次压缩后的下降 seq。
- 并发：log-only append 不阻塞；selected span 中间被替换必须阻塞；summary resolve 与 commit 之间 microtask 改写必须阻塞。
- 取消：repair 前、repair 后、summary 返回后、flush 期间四个点；断言后续 turn 实际能看到的输入，不仅断言 aborted 状态。
- 恢复：live orphan 应阻塞；seed 前 orphan 可视为旧 owner；fork cut 进 bracket 不伪造成功；重试必须重新建立 prompt/runtime facts。
- 观测：独立展示 model-visible surface、原始日志、人类 transcript、provider usage、route pressure 与 heuristic breakdown。一次 API failure 不代表全部回滚。

## 证据边界与未覆盖项

- 本文对每个重点链做静态三角验证，不构成仓库全部 reachable 历史的穷尽审阅，也未证明全部历史分支正确。
- 未验证 provider 的实际 tokenizer、图像计价正确率、缓存命中、摘要质量、真实磁盘故障概率；这些需要动态测试或服务端证据。
- 完整 Session 格式迁移、工具执行补偿、各 provider wire 协议、UI transcript 及通用 prompt 渲染由相邻专题负责。本文仅在会改变压缩决策或模型输入的地方跨入这些边界。
- 代码链接均固定到审计 HEAD；提交链接保留完整 SHA，可直接对 parent 验证变更。历史路径 `packages/compact/...` 在后续机械改名中迁移到 `packages/compaction/...`，不要因当前路径不存在误判旧提交不存在。
