# context:按冻结历史准备模型输入

**用途**:把确定的分支 head、已接纳输入、已提交消息和参考材料投影为模型可用的 canonical history,并在发送前计算预算、固定 payload。

**架构位置与职责边界**:不拥有会话事实——事实来自 records/timeline,写入和采用归 session;模型返回后由 conversation/tool 形成新事实。冻结请求可复查,重试复用同一 payload。职责详情见 [arch_example/core/context](../../../../../arch_example/core/context/README.md)(文本资产 prompts/ 与组装器 assembly/ 在 arch_example 中位于本目录下,本包平铺于 core/)。

**当前功能**(F1-F4、F10-1):

- generation:`build_generation_messages(instructions, content)` 产出 `[system, user]`,system 为 L0 围栏资产拼接声明指令;`load_fence()` 读取无工具围栏;`init_message(instructions)` 返回前缀文本(围栏+指令),供 conversation 前缀消息持久化使用。
- interactive:`build_interactive_messages(history)` 投影主 conversation 物理 history——前缀(0 号 system)恰好保留一次,其余已提交消息按序追加;消息体不克隆改写(append-only)。前缀去重规则:上下文读取不重复预置前缀,公开读取(messages surface)跳过 0 号。
- compaction(纯规则层,F10-1):不触发、不采样、不提交,只提供可单测、可重放的判定。`input_budget`/`fits` 做 §8.5 预算算术(W-O-H,等号不可派发);`closed_range` 在给定 head 快照与 `keepRecentTokens` 下选出**最老合法闭合区间**(只覆盖已终结 turn、不切开放调用/未配对回执、滚动压缩保持同一起点只延后终点,无合法切点返回 None);`summary_references`/`summary_input` 构造摘要请求(指令资产+选区内可引用对象清单,沿用 `[ref:ID]` 形态);`check_summary` 采用前校验(正常结束、无工具调用、五 headings 有序齐全、正文非空、引用不越出选区),不合格返回结构化拒绝而不是抛业务异常,按 §8.5 不进入模型修复循环;`new_compaction`/`adopted`/`checked_compactions` 定义 compaction 记录形状(`{source,summary,historyId,historyRef?,fromMessage,toMessage,from,to,previous?,replacement?}`)、一次性采用与重放校验(滚动记录须同起点且终点严格更晚)。
- 未实现:预算校正与 request 级接线、材料引用、assembly 分层组装。

**与 F10-2 的分工**:本目录只判断"哪些区间可以闭合、摘要请求长什么样、采用前校验什么"。触发时机(派发前预算检查→调用选区)、摘要模型调用与 attempt、采用提交(一次提交内写 compaction 记录)以及恢复续做归 F10-2(execution 层);其中触发与采用提交已由 `core/execution/compaction.py` 落地(F10-2a),恢复续做仍缺(F10-2b)。按 compaction 覆盖范围生成替换块、不改提交前驱的读路径投影归 F9-3。压缩**不改前驱、不删原消息**:选区函数只返回描述性 span 与现有消息身份,不产生任何写记录(见 `test_compaction_rules.py` 的 `test_selection_writes_nothing`)。

**文件**

- `__init__.py`:包入口,再导出组装函数。
- `messages.py`:generation/interactive 消息组装、前缀文本与围栏资产读取。
- `compaction.py`:压缩纯规则层——预算算术、闭合选区选择、摘要输入与引用清单、采用校验、compaction 记录形状与重放校验。

**共同合同**:[根 openspec](../../../../../openspec/) · [generation-channel](../../../../../openspec/specs/generation-channel/spec.md) · [interactive-channel](../../../../../openspec/specs/interactive-channel/spec.md) · [timeline-branches](../../../../../openspec/specs/timeline-branches/spec.md)