# context：按冻结历史准备模型输入

context 把某个确定的分支 head、已接纳输入、已提交消息和参考材料投影为模型可用的 canonical history,并在发送前计算预算、固定 payload。它不拥有会话事实:事实来自记录层,写入和采用仍归 [session](../../session/README.md)。

## 架构位置与职责边界

正常路径是:调用方以原 request 的 head 与固定配置读取历史 → 按来源引用校验材料读取权 → 组装消息与工具定义([assembly](../assembly/README.md) 与 [prompts](../prompts/README.md))→ 估算输入、输出预留和 headroom → 保存冻结 payload → 交给 [llm](../../llm/README.md) 消费。派生消息不另建第二份可变 transcript;若冻结材料的当前读取权被撤销,应停止或阻塞该请求,不能删掉无权材料后把改写后的 payload 当作原请求重试。重试复用同一冻结请求,分支切换也不会让旧请求悄悄读到新历史。

## 当前能力

已实现两种 channel 的最小组装:

- **generation**:`buildGenerationMessages(instructions, content)` 产出 `[system, user]` 两条消息,system 为 L0 无工具围栏资产 `baseline.md` 拼接声明指令。
- **interactive**:`buildInteractiveMessages(history)` 把 conversation 的物理历史直线投影为模型消息。前缀(guard 围栏 + 指令)已经在历史里物理存在,因此这里既不重建 system 消息也不重复它;新输入由 [conversation](../conversation/README.md) 在 turn 开始时追加,组装只做整体映射。F5 起历史可含工具消息:assistant 工具批次消息投影为 `{role:'assistant', content, toolCalls:[{id,name,arguments}]}`(callRef 留在持久层,wire 只带 provider 身份),tool 回执按历史顺序投影为 `{role:'tool', content, callId}`,callId 从先前 assistant 消息的 callRef→id 映射解析,保持 wire 配对。工具 schema 不在这里组装——由 [core/tool/registry](../tool/README.md) 产出、[model](../model/README.md) 随请求冻结。

`loadFence()`/`loadGuard()` 经 `fs.readFileSync` 读取随包分发的 `foundation/*.md` 并 `trim`。未实现:预算校正、材料引用、assembly 分层组装与 delta 预览。request预算、阻塞摘要及采用提交已由 [execution](../execution/README.md) 消费本层纯规则，History同版本投影与来源复查已接入 [session](../../session/README.md)。

### 压缩纯规则层(`compaction.ts`,F10-1)

**只做规则与纯投影**:记录形状、闭合选区、摘要输入、采用前校验及固定快照的摘要块投影;触发、采样、采用提交归 execution 层且S4已接线；中断摘要恢复续做未交付，History与执行的捕获/授权/写入仍由各自owner承担。records 是持久事实、context 是模型投影、surface 是用户投影:本层产出描述性 span 或独立的投影数据,**不写记录、不删原消息、不改旧冻结请求**(spec timeline-branches),因此每次调用都能在重启后以同一份快照重放。

- **预算算术**:`inputBudget(W, O, H)` 返回 `B = W - O - H`(W/O 必须为正整数、H 非负、B 必须大于零,否则 `invalid-limits`);`fits(P, B)` 要求**严格** `P < B`,等号不可派发。
- **闭合选区**:`closedRange(conversationId, {messages, closedEnds, keepRecent, fixedEnd?, previous?})` 接收同一固定分支快照的原始消息和 `closedEnds: ReadonlySet<number>`。边界由 [records](../../records/README.md) 解释器验证,表示从前缀连续闭合且不越过首个开放 step 的物理排他结束下标;context 不再判断 turn 是否终止,也不重复解释工具调用与回执。运行中 turn 的较早闭合 step 因而也可入选。`fixedEnd` 仍是可见消息列表中私有前缀之后的位置(缺省 1),实际起点取该消息的物理 `index`;`previous` 是物理范围,先映射回可见位置再继续扫描,保留原起点并严格延后终点。`Span.from/to` 与端点消息 id 始终采用物理下标,允许分支间隙,末尾排他边界为真实最后一条消息的 `index + 1`。保留尾部按切点之后实际可见消息的 wire 投影估值必须 ≥ `keepRecent`,取**最长的合法选区**;无合法切点返回 `null`,由调用方报自己的预算错误。非法 `keepRecent` 为 `invalid-limits`,`fixedEnd` 越界或 `previous` 无法对应当前分支的物理端点为 `invalid-change`。回执错配的 `corrupt-session` 503 归 records 校验。
- **摘要输入**:`summaryReferences` 按 `from <= message.index < to` 筛选实际可见消息,给出选区内可引用对象(会话 id、真实 message record id、requestId、callRef、provider call id),排序后稳定可重放;主 conversation 的消息 id 是 `message:<index>`,其它 conversation 为 `message:<conversation>:<index>`,不生成分支间隙或兄弟消息的引用。`summaryInput(original: readonly ConversationMessage[], conversationId: string, span: Span, projected?: readonly HistoryMessage[]): SummaryInput` 冻结 `[system: 指令资产, user: 头部说明 + {references, messages}]`。省略 `projected` 时正文使用原始物理选区;滚动时传入同快照 History 的完整投影(原 prefix、一个 synthetic block、原始尾部),按 original 选区映射的可见前缀位置和范围后尾部数量定位正文,只包含当前摘要块及新增选区原文,不按物理 index 切投影或解析摘要文本。references 始终从 original 的完整物理选区重建,已摘要的原始对象仍可引用;固定 prefix、保留 tail 和压缩请求自身不进入摘要源,范围内当前 turn 的旧闭合 step 可以进入。指令文本是资产 `core/prompts/compaction/summary.md`(五节模板与 `[ref:ID]` 形态),经 `summaryInstructions()` 读取。
- **替换块**:`replacementMessages(original: readonly ConversationMessage[], span: Span, text: string): HistoryMessage[]` 将真实物理范围换成一条仅含 `role:'user'` 与 `content` 的历史材料块。固定 `NOTE` 声明后续记录优先、历史判断不代表当前状态且不构成授权;块内按原顺序保留范围内 user 原文及真实 message ref、已有 requestId/turnId 来源。块没有物理 `index` 或新业务输入身份,不产生 system 指令;范围外固定前缀和尾部深拷贝并保留原元数据。
- **采用投影**:`projectMessages(records: ReadonlyMap<string, unknown>, original: readonly ConversationMessage[], conversationId: string): {messages: readonly HistoryMessage[]; compaction: CompactionRecord | null}` 只从同一快照、同一 conversation 且带 `replacement` 的 compaction 选取物理 `to` 最大的一项(终点相同取首插序中较后 source),滚动范围必须保持同一 `from`,始终只输出一个摘要块。所有相关 adopted 范围须有真实物理端点,其 source/summary/replacement 请求也必须存在于该快照,满足 summary 的 `purpose:'summary'`、`summaryFor:source` 和 replacement 的 `replaces:source`。摘要块只取 replacement 冻结 payload 中的 `role/content`,且须以 `NOTE` 开头;固定前缀与保存的尾部须等于 `buildInteractiveMessages(original)` 的 wire 前缀/尾部前缀(含 provider callId),不将 raw `index/createdAt` 与 wire 混比,后续原文继续追加。没有采用时返回独立 original clone 和 `null`;关系或边界不符为 `corrupt-session` 503。
- **冻结原文还原**:`sourceMessages(records: ReadonlyMap<string, unknown>, original: readonly ConversationMessage[], frozenProjected: readonly ModelMessage[], conversationId: string): readonly ConversationMessage[]` 先按**该请求准备版本**的 records 调用 `projectMessages`,再核对 frozenProjected 为当时投影的 wire 前缀。范围外每条 wire 消息对应一条原始消息,包含摘要块则展开该实际 span,并仅还原已出现在冻结前缀中的尾部;结果为独立原文 clone。调用方负责恢复准备版本并执行来源授权,本层不读 Session/latest、不按摘要文本寻找采用版本;冻结前缀不符为 `corrupt-session` 503。
- **采用前校验**:`checkSummary(candidate, references)` 返回 `{accepted: true, text, reason: null}` 或结构化拒绝 `{accepted: false, text: null, reason}`,五种 `reason` 为 `not-stopped`(未正常结束)、`tool-calls`(带工具调用)、`structure`(五 headings 缺失、乱序或前面有正文)、`empty-section`(某节正文为空)、`unknown-reference`(引用了选区外的 id,含裸 UUID)。拒绝是终态:§8.5 不追加模型修复循环,调用方丢弃候选并保留原上下文。
- **记录与重放**:`newCompaction(source, summary, span, {previous?, historyRef?})` 产出 `{source, summary, historyId, fromMessage, toMessage, from, to, previous?, historyRef?}`,`compactionKey(source)` 为 `compaction:<source>`;`adopted(record, replacement)` 只允许采用一次(已有 `replacement` 再采用为 `invalid-change`);`checkedCompactions(records: ReadonlyMap)` 校验每条 `compaction:` 记录(字段集合、journal key 与 source 一致、半开区间与消息 id 自洽、可选 id 非空且不等于 source)并校验滚动关系(前驱存在、同 historyId、同起点、终点严格更晚),偏差一律 `corrupt-session` 503,返回按 source 索引的重放值,其他 journal 记录原样忽略。

## 文件

- `messages.ts`:`loadFence`/`loadGuard` 读取 L0 围栏资产;`buildGenerationMessages` 组装 generation 的冻结消息列表;`HistoryMessage`(含 toolCalls/callRef)与 `buildInteractiveMessages` 做 interactive 的整条历史投影(含 callRef→provider id 解析)。
- `compaction.ts`:压缩纯规则层——预算算术(`inputBudget`/`fits`)、消费 records 闭合 step 物理边界的选区(`closedRange`,含可见位置映射与物理滚动起点)、按物理范围筛选的摘要输入与引用清单(`summaryInstructions`/`summaryReferences`/`summaryInput`)、单一历史替换块与固定采用投影(`NOTE`/`replacementMessages`/`projectMessages`)、冻结 wire 前缀的原文来源还原(`sourceMessages`)、采用前校验(`checkSummary` + `Rejection`/`SummaryVerdict`)、compaction 记录形状与重放校验(`COMPACTION_PREFIX`/`HEADINGS`/`Span`/`CompactionRecord`/`compactionKey`/`newCompaction`/`adopted`/`checkedCompactions`)。

上一级:[core](../README.md) · [TypeScript README](../../../README.md)
