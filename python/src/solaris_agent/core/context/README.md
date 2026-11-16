# context:按冻结历史准备模型输入

## 用途:

把确定的分支 head、已接纳输入、已提交消息和参考材料投影为模型可用的 canonical history,并在发送前计算预算、固定 payload。

## 架构位置与职责边界:

- 不拥有会话事实——事实来自 records/timeline,写入和采用归 session;模型返回后由 conversation/tool 形成新事实。
  - 冻结请求可复查,重试复用同一 payload。
  - 职责详情见 [arch_example/core/context](../../../../../arch_example/core/context/README.md)(文本资产 prompts/ 在 arch_example 中位于本目录下,本包平铺于 core/)。
  - 上下文组装在本目录 [messages.py](messages.py);arch_example 的 `assembly` L0→L3 分层经评审判定不立项。

## 当前功能(F1-F4、F10-1):

- generation:`build_generation_messages(instructions, content)` 产出 `[system, user]`,system 为 L0 围栏资产拼接声明指令;
  - `load_fence()` 读取无工具围栏;
  - `init_message(instructions)` 返回前缀文本(围栏+指令),供 conversation 前缀消息持久化使用。
- interactive:`build_interactive_messages(history, turns=None, calls=None)` 克隆由 session History 准备的目标 conversation 模型投影;前缀恰好一次,物理消息 index 可稀疏且不重编号,已提交消息的顺序与身份(reasoning/blocks/引用)不改。
  - `turns` 给出持久 turn 记录时,仅当**紧邻当前 turn 的上一个 turn** 状态为 `cancelled` 且其工具调用均已有回执,才在两段消息的间隙插入一条 system 停止说明。
  - 正文只有该 turnId、停止 code(记录无 code 时用 status),以及 `calls`(按 callRef)里 `error.code` 等于该停止码且对应工具消息 `isError` 为真的调用数;不读回执正文,带 details 的 JSON 与纯文本同一计数。
  - 不写 discarded 输入、候选回答或未完成目标,也不把说明落成对话消息。
  - `stop_note(turn_id,code,count)` 与 `is_stop_explanation(message)` 用同一 `STOP_NOTE` 模板和同一 role 生成并识别这条注入:识别会按捕获字段重新渲染并比较全文,只认本投影会生成的那条 system 说明,用户真实输入即使正文恰好相同也仍是原文。
  - 没有这种已收尾取消时,投影与原来的克隆相同。
  - 分支解析、当前授权与全物理完整性检查归 [session/history](../../session/history.py),公开页保留原文并跳过 0 号。
- compaction(纯规则层,F10-1):不触发、不采样、不提交,只提供可单测、可重放的判定。
  - `input_budget`/`fits` 做 §8.5 预算算术(W-O-H,等号不可派发);
  - `closed_range` 接收记录层提供的 `closed_ends` 物理排他结束下标,在给定 head 快照与 `keepRecentTokens` 下选出**最长合法闭合区间**(按物理 index 保留历史身份,滚动压缩保持同一起点只延后终点,无合法切点返回 None);
  - turn 状态与工具调用/回执配对由提供切点的记录层负责。
  - `summary_references`/`summary_input` 构造摘要请求(指令资产+选区内可引用对象清单,沿用 `[ref:ID]` 形态);
  - 选区后由纯 `summary_material` 独立克隆每条材料,仅对显式带合法完整 blocks 的 assistant 核对 text blocks 顺序拼接等于原 content 后省略 content,保留全部 blocks、身份和其他 metadata；
  - 未带 blocks 的旧 assistant 与其他角色保持原表示。
  - 首轮、滚动摘要和 Session reader 的冻结 body 核对使用同一投影,reader 不调用摘要组装或读取指令资产；
  - 已知 blocks 形状或正文矛盾报 `corrupt-session`/503,原消息、来源范围和引用不变,估值仍取实际 payload;
  - `check_summary` 采用前校验(正常结束、无工具调用、五 headings 有序齐全、正文非空、引用不越出选区),不合格返回结构化拒绝而不是抛业务异常,按 §8.5 不进入模型修复循环;
  - `new_compaction`/`adopted`/`checked_compactions` 定义 compaction 记录形状(`{source,summary,historyId,historyRef?,fromMessage,toMessage,from,to,previous?,replacement?}`)、
  - 一次性采用与重放校验(滚动记录须同起点且终点严格更晚)。
- 未实现:预算校正（headroom 固定 0，无 usage 校正）。
  - `assembly` 分层经评审判定不立项，上下文组装即在 [messages.py](messages.py)。
  - 摘要可引用对象已由 `summary_references`（[compaction.py](compaction.py)）落地；请求级触发、采样与采用已由 [core/execution/compaction.py](../execution/compaction.py) 接线。

## 与 F10-2 的分工:

- 本目录从调用方提供的闭合边界中选择预算允许的区间、构造摘要请求并执行采用前校验。
  - 触发时机(派发前预算检查→调用选区)、摘要模型调用与 attempt、采用提交(一次提交内写 compaction 记录)以及恢复续做归 F10-2(execution 层);其中触发与采用提交已由 `core/execution/compaction.py` 落地(F10-2a),恢复续做仍缺(F10-2b)。
  - 按 compaction 覆盖范围生成替换块的纯投影已由 `project_messages` 落地:只采用传入快照内带 replacement 的记录,核对源/摘要/replacement 请求和真实原消息边界,滚动覆盖只输出最新一块。
  - `closed_range` 在可见列表找位置后转换为物理半开 index,`range_messages`、摘要 refs、保留输入与替换都按 `message.index` 筛选;滚动摘要输入可复用已采用投影加新增原文,原输入引用仍从原文重建。
  - 分支与来源授权由 session History 调用方固定,本模块不读取 Journal。
  - 压缩**不改前驱、不删原消息**:选区函数只返回描述性 span 与现有消息身份,不产生任何写记录(见 [`../../../../tests/test_compaction_rules.py`](../../../../tests/test_compaction_rules.py) 的 `test_selection_writes_nothing`)。

## 文件

- `__init__.py`:包入口,再导出组装函数。
- `messages.py`:generation/interactive 消息组装、前缀文本、围栏资产读取,以及紧邻已取消 turn 的停止说明投影;`stop_note`/`is_stop_explanation` 是这条投影的唯一生成与识别入口,供来源还原忽略注入。
- `compaction.py`:压缩纯规则与同快照模型投影——预算、稀疏物理闭合选区、摘要输入/引用/保留输入、采用校验、compaction 记录重放、`replacement_messages` 与 `project_messages` 的单块替换。
  - `source_messages` 接收冻结请求当时的 records,按该位置确定的采用状态还原已使用投影的原始来源前缀,不按摘要文字相等推断身份;冻结 payload 里的停止说明是投影注入而不是原文,核对前两侧都去掉它,前缀游标、`indexes` 收集与压缩块覆盖范围按原逻辑不变。

## 共同合同:

- [根 openspec](../../../../../openspec/) ·
  - [generation-channel](../../../../../openspec/specs/generation-channel/spec.md) ·
  - [interactive-channel](../../../../../openspec/specs/interactive-channel/spec.md) ·
  - [timeline-branches](../../../../../openspec/specs/timeline-branches/spec.md)