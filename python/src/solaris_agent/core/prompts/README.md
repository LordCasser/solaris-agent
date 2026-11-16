# prompts:上下文组装的文本资产

## 用途:

承载 prompt 文本资产(L0 固定围栏 foundation 与 compaction 摘要模板);prompt 是数据不是代码,文案修改不触碰代码。原设计的 L2 环境段模板不立项。

## 架构位置与职责边界:

- 资产只含文本与 `{占位}`,不含逻辑;L2 占位没有填充方——`assembly` 分层经评审判定不立项,上下文组装在 [context/messages.py](../context/messages.py)。
  - L1 声明指令来自 definitions,L3 历史投影归 context 核心;L0 结构变更须三语言同步验收。
  - arch_example 中本目录位于 `core/context/prompts`,本包平铺于 core/ 下;资产文件从 [arch_example/core/context/prompts](../../../../../arch_example/core/context/prompts/README.md) 逐字节拷入,单一来源。

## 当前功能:

- 已拷入 L0 foundation 资产两份:`baseline.md`(无工具围栏,generation 最小闭环经 [context](../context/README.md) 读取)与 `guard.md`(带工具围栏,当前无读取方,随 L0 资产对一起搬运保持三语言同源);
  - 另拷入 compaction 摘要模板 `compaction/summary.md`(F10-1,[context/compaction.py](../context/compaction.py) 在模块加载时读入为 `SUMMARY_INSTRUCTIONS`,作为摘要请求的 system 消息)。
  - L2 sections 模板与占位填充不在计划内(`assembly` 分层不立项)。

## 文件

- `__init__.py`:包入口,暂无实现(资产为数据文件)。
- `foundation/baseline.md`:无工具固定围栏(拷自 arch_example)。
- `foundation/guard.md`:材料隔离围栏(拷自 arch_example,当前未读取)。
- `compaction/summary.md`:摘要指令模板(五节结构+`[ref:ID]` 引用约束,拷自 arch_example 逐字节一致)。

## 共同合同:

[根 openspec](../../../../../openspec/)
