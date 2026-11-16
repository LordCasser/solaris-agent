# context：按冻结历史准备模型输入

context 把某个确定的分支 head、已接纳输入、已提交消息和参考材料投影为模型可用的 canonical history,并在发送前计算预算、固定 payload。它不拥有会话事实:事实来自记录层,写入和采用仍归 [session](../../session/README.md)。

## 架构位置与职责边界

正常路径是:
- 调用方以原 request 的 head 与固定配置读取历史 → 按来源引用校验材料读取权 → 组装消息与工具定义(本目录的 [messages.ts](messages.ts) 与 [prompts](../prompts/README.md) 资产)→ 估算输入、输出预留和 headroom → 保存冻结 payload → 交给 [llm](../../llm/README.md) 消费。
- 派生消息不另建第二份可变 transcript;
- 若冻结材料的当前读取权被撤销,应停止或阻塞该请求,不能删掉无权材料后把改写后的 payload 当作原请求重试。
- 重试复用同一冻结请求,分支切换也不会让旧请求悄悄读到新历史。

## 当前能力

已实现两种 channel 的最小组装:

- **generation**:`buildGenerationMessages(instructions, content)` 产出 `[system, user]` 两条消息,system 为 L0 无工具围栏资产 `baseline.md` 拼接声明指令。
- **interactive**:
  - `buildInteractiveMessages(history, turns?, calls?)` 把 conversation 的物理历史投影为冻结逻辑消息。
  - 前缀(guard 围栏 + 指令)已经在历史里物理存在,因此这里既不重建 system 消息也不重复它;
  - 新输入由 [conversation](../conversation/README.md) 在 turn 开始时追加,组装只做整体映射。
  - `turns`/`calls` 是同一快照里按 turnId、callRef 索引的持久记录。
  - 仅当紧邻当前 turn 的上一个 turn 状态为 `cancelled`、记录 `turnId` 与之一致、且该 turn 的工具调用都已有回执时,才在两段投影的间隙插入一条 system 停止说明:`停止说明 turnId={id} code={code} stopReceipts={n}`。
  - `code` 取记录的非空 code,否则用 status;
  - `n` 只计该 turn 上 `isError` 为真的回执,按 callRef 读取调用记录的 `error.code` 且等于该停止码,同一 callRef 只计一次,不读回执正文(带 details 的 JSON 与纯文本同一口径)。
  - 说明只有 role/content,不含 responseRef、blocks、候选正文、discarded 输入或未完成目标,也不落成对话消息。
  - `isStopExplanation` 把这条说明标成投影注入而不是来源消息:来源还原从冻结 payload 和重建 wire 两侧去掉它,不把它算进原文游标,否则前缀核对会报 corrupt-session,或把下一条原文多绑进来。
  - 正常、失败、运行中、回执未配齐或不传 `turns` 时不插入。
  - 显式携 `responseRef` 的 assistant 返回完整原 JSON 消息的独立深拷贝,保留 content、完整有序 blocks、index/turnId、可选 requestId、createdAt、toolCalls 中的 callRef 与其余 metadata,不重绑到下一请求 owner。
  - 无引用 assistant 仍只投影 role/content 与可选 `{id,name,arguments}` 工具声明,显式 blocks 另保独立副本;
  - 无 blocks、无引用的旧消息保持原形状,不按相等正文补引用。
  - 其余角色沿原投影,tool 回执按历史顺序从原 assistant toolCalls 建立 callRef→provider id 映射,返回 `{role:'tool', content, callId}`。
  - 引用归属、完整性和 blocks 正确性由 Session／codec 边界保证,context 不查询归属、不写 Journal。
  - Chat Completions adapter 继续按现有白名单输出 content、provider 工具 id/参数与按原顺序拼接的 reasoning_content,身份和内部 callRef 不进入端点;
  - 唯一 estimator 消费同一 wire 投影,metadata 不增加 E。
  - 此项只保留冻结逻辑 payload,嵌套引用物理去重与消息生产者由各自任务接线,详见[冻结引用合同](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md#冻结-payload-中的-assistant-引用)。
  - 工具 schema 不在这里组装——由 [core/tool/registry](../tool/README.md) 产出、[model](../model/README.md) 随请求冻结。

`loadFence()`/`loadGuard()` 经 `fs.readFileSync` 读取随包分发的 `foundation/*.md` 并 `trim`。
- 未实现:预算校正、材料引用与 delta 预览;
- `assembly` 分层经评审判定不立项,组装入口就是本目录 [messages.ts](messages.ts)。
- request预算、阻塞摘要及采用提交已由 [execution](../execution/README.md) 消费本层纯规则，History同版本投影与来源复查已接入 [session](../../session/README.md)。

### 压缩纯规则层(`compaction.ts`,F10-1)

### **只做规则与纯投影**:

- 记录形状、闭合选区、摘要输入、采用前校验及固定快照的摘要块投影;
- 触发、采样、采用提交归 execution 层且S4已接线；
- 中断摘要恢复续做未交付，History与执行的捕获/授权/写入仍由各自owner承担。
- records 是持久事实、context 是模型投影、surface 是用户投影:本层产出描述性 span 或独立的投影数据,**不写记录、不删原消息、不改旧冻结请求**(spec timeline-branches),因此每次调用都能在重启后以同一份快照重放。

- **预算算术**:`inputBudget(W, O, H)` 返回 `B = W - O - H`(W/O 必须为正整数、H 非负、B 必须大于零,否则 `invalid-limits`);`fits(P, B)` 要求**严格** `P < B`,等号不可派发。
- **闭合选区**:
  - `closedRange(conversationId, {messages, closedEnds, keepRecent, fixedEnd?, previous?})` 接收同一固定分支快照的原始消息和 `closedEnds: ReadonlySet<number>`。
  - 边界由 [records](../../records/README.md) 解释器验证,表示从前缀连续闭合且不越过首个开放 step 的物理排他结束下标;
  - context 不再判断 turn 是否终止,也不重复解释工具调用与回执。
  - 运行中 turn 的较早闭合 step 因而也可入选。
  - `fixedEnd` 仍是可见消息列表中私有前缀之后的位置(缺省 1),实际起点取该消息的物理 `index`;
  - `previous` 是物理范围,先映射回可见位置再继续扫描,保留原起点并严格延后终点。
  - `Span.from/to` 与端点消息 id 始终采用物理下标,允许分支间隙,末尾排他边界为真实最后一条消息的 `index + 1`。
  - 保留尾部按切点之后实际可见消息的 wire 投影估值必须 ≥ `keepRecent`,取**最长的合法选区**;
  - 无合法切点返回 `null`,由调用方报自己的预算错误。
  - 非法 `keepRecent` 为 `invalid-limits`,`fixedEnd` 越界或 `previous` 无法对应当前分支的物理端点为 `invalid-change`。
  - 回执错配的 `corrupt-session` 503 归 records 校验。
- **摘要输入**:
  - `summaryReferences` 按 `from <= message.index < to` 筛选实际可见消息,给出选区内可引用对象(会话 id、真实 message record id、requestId、callRef、provider call id),排序后稳定可重放;
  - 主 conversation 的消息 id 是 `message:<index>`,其它 conversation 为 `message:<conversation>:<index>`,不生成分支间隙或兄弟消息的引用。
  - `summaryInput(original: readonly ConversationMessage[], conversationId: string, span: Span, projected?: readonly HistoryMessage[]): SummaryInput` 冻结 `[system: 指令资产, user: 头部说明 + {references, messages}]`。
  - 省略 `projected` 时正文使用原始物理选区;
  - 滚动时传入同快照 History 的完整投影(原 prefix、一个 synthetic block、原始尾部),按 original 选区映射的可见前缀位置和范围后尾部数量定位正文,只包含当前摘要块及新增选区原文,不按物理 index 切投影或解析摘要文本。
  - references 始终从 original 的完整物理选区重建,已摘要的原始对象仍可引用;
  - 固定 prefix、保留 tail 和压缩请求自身不进入摘要源,范围内当前 turn 的旧闭合 step 可以进入。
  - 指令文本是资产 `core/prompts/compaction/summary.md`(五节模板与 `[ref:ID]` 形态),经 `summaryInstructions()` 读取。
- **摘要单份正文**:
  - `summaryMaterial(messages)` 是摘要 writer 与 [Session 原材料 reader](../../session/requestMaterial.ts) 共用的纯投影；
  - 先由各调用方完成原物理范围或滚动可见 slice 选区，再返回独立深拷贝。
  - 仅显式带 `blocks` 的 assistant 省略 `content`，要求 blocks 为精确 `{type,text}` 的有序 text/reasoning 数组，且 string content 等于所有 text 块顺序拼接；
  - 已知形状或正文矛盾为 `corrupt-session` 503。
  - 保留完整 reasoning、空块、相邻块、交错顺序及 index/turnId/requestId/responseRef/toolCalls/其他 metadata；
  - 旧无 blocks assistant、其他 role、synthetic user 块及嵌套业务 JSON 原样保留，不递归处理。
  - `summaryInput` 与 reader 的冻结 body 严格核对都调用此规则，不接受显式 blocks assistant 再带重复 content 的另一表示。
  - Session 仍从原完整消息选区展开 producer 并进行当前授权；
  - reader 不调用摘要资产或写侧组装。
  - 历史、普通模型请求、引用、范围和预算不变，E 仍由实际 wire 的唯一 estimator 得出。
  - 详见[单份正文合同](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md#摘要请求中的单份正文)。
- **替换块**:
  - `replacementMessages(original: readonly ConversationMessage[], span: Span, text: string): HistoryMessage[]` 将真实物理范围换成一条仅含 `role:'user'` 与 `content` 的历史材料块。
  - 固定 `NOTE` 声明后续记录优先、历史判断不代表当前状态且不构成授权;
  - 块内按原顺序保留范围内 user 原文及真实 message ref、已有 requestId/turnId 来源。
  - 块没有物理 `index` 或新业务输入身份,不产生 system 指令;
  - 范围外固定前缀和尾部深拷贝并保留原元数据。
- **采用投影**:
  - `projectMessages(records: ReadonlyMap<string, unknown>, original: readonly ConversationMessage[], conversationId: string): {messages: readonly HistoryMessage[]; compaction: CompactionRecord | null}` 只从同一快照、
  - 同一 conversation 且带 `replacement` 的 compaction 选取物理 `to` 最大的一项(终点相同取首插序中较后 source),
  - 滚动范围必须保持同一 `from`,
  - 始终只输出一个摘要块。
  - 所有相关 adopted 范围须有真实物理端点,其 source/summary/replacement 请求也必须存在于该快照,满足 summary 的 `purpose:'summary'`、`summaryFor:source` 和 replacement 的 `replaces:source`。
  - 摘要块只取 replacement 冻结 payload 中的 `role/content`,且须以 `NOTE` 开头;
  - 固定前缀与保存的尾部须等于 `buildInteractiveMessages(original)` 的冻结逻辑前缀/尾部前缀(含 provider callId；显式引用 assistant 同时核对完整原 metadata 与 blocks),实际端点 wire 仍由 adapter 白名单决定,后续原文继续追加。
  - 没有采用时返回独立 original clone 和 `null`;
  - 关系或边界不符为 `corrupt-session` 503。
- **冻结原文还原**:
  - `sourceMessages(records: ReadonlyMap<string, unknown>, original: readonly ConversationMessage[], frozenProjected: readonly ModelMessage[], conversationId: string): readonly ConversationMessage[]` 先按**该请求准备版本**的 records 调用 `projectMessages`,再核对 frozenProjected 为当时投影的冻结逻辑前缀。
  - 停止说明是投影注入、不是原文:核对前从冻结 payload 和 `buildInteractiveMessages` 重建的 wire 两侧去掉它,游标不计入这条说明。
  - 范围外每条投影消息对应一条原始消息,包含摘要块则展开该实际 span,并仅还原已出现在冻结前缀中的尾部;
  - 结果为独立原文 clone。
  - 调用方负责恢复准备版本并执行来源授权,本层不读 Session/latest、不按摘要文本寻找采用版本;
  - 冻结逻辑前缀不符为 `corrupt-session` 503。
- **采用前校验**:
  - `checkSummary(candidate, references)` 返回 `{accepted: true, text, reason: null}` 或结构化拒绝 `{accepted: false, text: null, reason}`,五种 `reason` 为 `not-stopped`(未正常结束)、`tool-calls`(带工具调用)、`structure`(五 headings 缺失、乱序或前面有正文)、`empty-section`(某节正文为空)、`unknown-reference`(引用了选区外的 id,含裸 UUID)。
  - 拒绝是终态:§8.5 不追加模型修复循环,调用方丢弃候选并保留原上下文。
- **记录与重放**:
  - `newCompaction(source, summary, span, {previous?, historyRef?})` 产出 `{source, summary, historyId, fromMessage, toMessage, from, to, previous?, historyRef?}`,`compactionKey(source)` 为 `compaction:<source>`;
  - `adopted(record, replacement)` 只允许采用一次(已有 `replacement` 再采用为 `invalid-change`);
  - `checkedCompactions(records: ReadonlyMap)` 校验每条 `compaction:` 记录(字段集合、journal key 与 source 一致、半开区间与消息 id 自洽、可选 id 非空且不等于 source)并校验滚动关系(前驱存在、同 historyId、同起点、终点严格更晚),偏差一律 `corrupt-session` 503,返回按 source 索引的重放值,其他 journal 记录原样忽略。

## 文件

- `messages.ts`:
  - `loadFence`/`loadGuard` 读取 L0 围栏资产;
  - `fencePrefix`/`guardPrefix` 分别是 generation 与持久会话的「围栏+指令」前缀装配(选择器选中的指令预设复用同一装配,历史消息本身不改);
  - `buildGenerationMessages` 组装 generation 的冻结消息列表;
  - 内部 `HistoryMessage` 描述原消息的可选身份、blocks、引用与回执 `isError`,`FactTable` 是按 id 索引的 turn/call 事实,`buildInteractiveMessages` 保留显式 assistant 引用的完整原 JSON、深拷贝 blocks,沿原 toolCalls 解析回执的 provider id,并在紧邻且已收尾的 cancelled turn 与当前 turn 之间投影一条不落库的停止说明;
  - `isStopExplanation` 识别这条投影注入,供来源还原忽略。
- `compaction.ts`:
  - 压缩纯规则层——预算算术(`inputBudget`/`fits`)、
  - 消费 records 闭合 step 物理边界的选区(`closedRange`,含可见位置映射与物理滚动起点)、
  - 按物理范围筛选的摘要输入与引用清单(`summaryInstructions`/`summaryReferences`/`summaryMaterial`/`summaryInput`)、
  - 单一历史替换块与固定采用投影(`NOTE`/`replacementMessages`/`projectMessages`，内部导出的 `replacementBlock` 也供 [session/requestMaterial](../../session/requestMaterial.ts) 在原 source wire 和真实物理端点上复核已采用块，不改变现有投影规则)、
  - 冻结 wire 前缀的原文来源还原(`sourceMessages`)、
  - 采用前校验(`checkSummary` + `Rejection`/`SummaryVerdict`)、
  - compaction 记录形状与重放校验(`COMPACTION_PREFIX`/`HEADINGS`/`Span`/`CompactionRecord`/`compactionKey`/`newCompaction`/`adopted`/`checkedCompactions`)。

上一级:[core](../README.md) · [TypeScript README](../../../README.md)
