# context：按冻结历史准备模型输入

context 把某个确定的分支 head、已接纳输入、已提交消息和参考材料投影为模型可用的 canonical history,并在发送前计算预算、固定 payload。它不拥有会话事实:事实来自记录层,写入和采用仍归 [session](../../session/README.md)。

## 架构位置与职责边界

正常路径是:调用方以原 request 的 head 与固定配置读取历史 → 按来源引用校验材料读取权 → 组装消息与工具定义([assembly](../assembly/README.md) 与 [prompts](../prompts/README.md))→ 估算输入、输出预留和 headroom → 保存冻结 payload → 交给 [llm](../../llm/README.md) 消费。派生消息不另建第二份可变 transcript;若冻结材料的当前读取权被撤销,应停止或阻塞该请求,不能删掉无权材料后把改写后的 payload 当作原请求重试。重试复用同一冻结请求,分支切换也不会让旧请求悄悄读到新历史。

## 当前能力

已实现两种 channel 的最小组装:

- **generation**:`buildGenerationMessages(instructions, content)` 产出 `[system, user]` 两条消息,system 为 L0 无工具围栏资产 `baseline.md` 拼接声明指令。
- **interactive**:`buildInteractiveMessages(history)` 把 conversation 的物理历史直线投影为模型消息。前缀(guard 围栏 + 指令)已经在历史里物理存在,因此这里既不重建 system 消息也不重复它;新输入由 [conversation](../conversation/README.md) 在 turn 开始时追加,组装只做整体映射。F5 起历史可含工具消息:assistant 工具批次消息投影为 `{role:'assistant', content, toolCalls:[{id,name,arguments}]}`(callRef 留在持久层,wire 只带 provider 身份),tool 回执按历史顺序投影为 `{role:'tool', content, callId}`,callId 从先前 assistant 消息的 callRef→id 映射解析,保持 wire 配对。工具 schema 不在这里组装——由 [core/tool/registry](../tool/README.md) 产出、[model](../model/README.md) 随请求冻结。

`loadFence()`/`loadGuard()` 经 `fs.readFileSync` 读取随包分发的 `foundation/*.md` 并 `trim`。未实现:预算校正与 request 级接线、材料引用、压缩的触发/提交、assembly 分层组装与 delta 预览。

### 压缩纯规则层(`compaction.ts`,F10-1)

**只做规则**:记录形状、闭合选区、摘要输入与采用前校验;触发、采样、采用提交与恢复续做归 F10-2(execution 层),按覆盖范围生成替换块、不改提交前驱的读路径投影归 F9-3。records 是持久事实、context 是模型投影、surface 是用户投影:本层只产出描述性 span 与既有消息身份,**不写记录、不删原消息**(spec timeline-branches),因此每次调用都能在重启后以同一份快照重放。

- **预算算术**:`inputBudget(W, O, H)` 返回 `B = W - O - H`(W/O 必须为正整数、H 非负、B 必须大于零,否则 `invalid-limits`);`fits(P, B)` 要求**严格** `P < B`,等号不可派发。
- **闭合选区**:`closedRange(conversationId, {messages, closedRequests, keepRecent, fixedEnd?, previous?})` 从固定前缀之后开始(`fixedEnd` 缺省为 1,即私有前缀之后),只扫描 `closedRequests` 列出的 request(其 turn 已终止;排队/运行/阻塞的 turn 与无 requestId 的消息一律打断扫描,故选区恒为已终结 turn 的连续前缀)。切点只落在 assistant/tool 消息且此刻无未配对调用,因此不会切开开放调用与其回执;回执找不到已声明的调用是 `corrupt-session` 503。保留尾部按 wire 投影后的完整输入估值必须 ≥ `keepRecent`,取**最长的合法选区**;滚动压缩以 `previous` 的原起点继续、只延后终点;无合法切点返回 `null`,由调用方报自己的预算错误。非法 `keepRecent` 为 `invalid-limits`,`fixedEnd`/`previous` 越界为 `invalid-change`。
- **摘要输入**:`summaryReferences` 给出选区内可引用对象(会话 id、`message:<conversation>:<index>`、requestId、callRef、provider call id),排序后稳定可重放;`summaryInput` 冻结 `[system: 指令资产, user: 头部说明 + {references, messages}]`,只含被替换范围,当前 turn 与压缩请求自身不进入摘要。指令文本是资产 `core/prompts/compaction/summary.md`(五节模板与 `[ref:ID]` 形态),经 `summaryInstructions()` 读取。
- **采用前校验**:`checkSummary(candidate, references)` 返回 `{accepted: true, text, reason: null}` 或结构化拒绝 `{accepted: false, text: null, reason}`,五种 `reason` 为 `not-stopped`(未正常结束)、`tool-calls`(带工具调用)、`structure`(五 headings 缺失、乱序或前面有正文)、`empty-section`(某节正文为空)、`unknown-reference`(引用了选区外的 id,含裸 UUID)。拒绝是终态:§8.5 不追加模型修复循环,调用方丢弃候选并保留原上下文。
- **记录与重放**:`newCompaction(source, summary, span, {previous?, historyRef?})` 产出 `{source, summary, historyId, fromMessage, toMessage, from, to, previous?, historyRef?}`,`compactionKey(source)` 为 `compaction:<source>`;`adopted(record, replacement)` 只允许采用一次(已有 `replacement` 再采用为 `invalid-change`);`checkedCompactions(records: ReadonlyMap)` 校验每条 `compaction:` 记录(字段集合、journal key 与 source 一致、半开区间与消息 id 自洽、可选 id 非空且不等于 source)并校验滚动关系(前驱存在、同 historyId、同起点、终点严格更晚),偏差一律 `corrupt-session` 503,返回按 source 索引的重放值,其他 journal 记录原样忽略。

## 文件

- `messages.ts`:`loadFence`/`loadGuard` 读取 L0 围栏资产;`buildGenerationMessages` 组装 generation 的冻结消息列表;`HistoryMessage`(含 toolCalls/callRef)与 `buildInteractiveMessages` 做 interactive 的整条历史投影(含 callRef→provider id 解析)。
- `compaction.ts`:压缩纯规则层——预算算术(`inputBudget`/`fits`)、闭合选区(`closedRange`,含滚动起点)、摘要输入与引用清单(`summaryInstructions`/`summaryReferences`/`summaryInput`)、采用前校验(`checkSummary` + `Rejection`/`SummaryVerdict`)、compaction 记录形状与重放校验(`COMPACTION_PREFIX`/`HEADINGS`/`Span`/`CompactionRecord`/`compactionKey`/`newCompaction`/`adopted`/`checkedCompactions`)。

上一级:[core](../README.md) · [TypeScript README](../../../README.md)
